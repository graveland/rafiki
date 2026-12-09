// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

func (db DatabaseConfig) envValue() (string, error) {
	if db.Mode == nil {
		if db.DSN != nil {
			return "", errors.New("database.dsn requires database.mode")
		}
		return "", nil
	}
	switch *db.Mode {
	case "embedded":
		if db.DSN != nil {
			return "", errors.New("database.dsn must not be set in embedded mode")
		}
		return "embedded", nil
	case "external":
		if db.DSN == nil {
			return "", errors.New("database.dsn is required in external mode")
		}
		v, err := renderDSN(*db.DSN)
		if err != nil {
			return "", fmt.Errorf("database.dsn: %w", err)
		}
		return v, nil
	default:
		return "", errors.New(`database.mode: expected "embedded" or "external"`)
	}
}

// SplitDSNPassword removes the password from a PostgreSQL URL or keyword DSN.
// If the password is specified more than once, all occurrences are removed;
// a URL query password overrides userinfo and the last keyword wins. If no
// password is present, the original DSN is returned unmodified.
func SplitDSNPassword(dsn string) (stripped, password string, ok bool, err error) {
	// Diagnostics must not contain input: even a malformed DSN may hold a secret.
	return splitDSNParameter(dsn, "password")
}

func splitDSNParameter(dsn, parameter string) (stripped, value string, ok bool, err error) {
	if strings.ContainsRune(dsn, 0) {
		return "", "", false, errors.New("DSN contains a NUL byte")
	}
	s := strings.TrimSpace(dsn)
	if !isDSNURL(s) {
		// Only the lowercase schemes are accepted by the daemon's DB reader.
		// The keyword parser rejects URI punctuation in assignment names.
		return splitKeywordParameter(dsn, parameter)
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", "", false, errors.New("invalid PostgreSQL URL")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return "", "", false, errors.New("invalid PostgreSQL URL query")
	}
	for key := range q {
		if key != parameter && strings.EqualFold(key, parameter) {
			return "", "", false, errors.New("DSN password parameter names must be lowercase")
		}
	}
	if pw, hasPassword := u.User.Password(); parameter == "password" && hasPassword {
		value, ok = pw, true
		if user := u.User.Username(); user != "" {
			u.User = url.User(user)
		} else {
			u.User = nil
		}
	}
	if pws, hasPassword := q[parameter]; hasPassword {
		value, ok = pws[0], true
		q.Del(parameter)
		u.RawQuery = q.Encode()
		u.ForceQuery = false
	}
	if !ok {
		return dsn, "", false, nil
	}
	return u.String(), value, true, nil
}

// RuntimeDSNParameters reads inline settings with pgx's URL and keyword syntax.
// Persistence deliberately uses the stricter SplitDSNPassword instead.
func RuntimeDSNParameters(dsn string) (map[string]string, error) {
	if strings.ContainsRune(dsn, 0) {
		return nil, errors.New("DSN contains a NUL byte")
	}
	params := make(map[string]string)
	if isDSNURL(dsn) {
		u, err := url.Parse(dsn)
		if err != nil {
			return nil, errors.New("invalid PostgreSQL URL")
		}
		if pw, ok := u.User.Password(); ok {
			params["password"] = pw
		}
		for k, values := range u.Query() {
			params[k] = values[0]
		}
		return params, nil
	}
	err := walkKeywords(dsn, false, func(key, value, _ string) error {
		params[key] = value
		return nil
	})
	return params, err
}

// AddDSNCredentials adds only credentials the caller has determined are unset.
// Prefix keyword assignments so an empty final value stays at end of input.
func AddDSNCredentials(dsn, password, sslPassword string) (string, error) {
	if password == "" && sslPassword == "" {
		return dsn, nil
	}
	if isDSNURL(dsn) {
		u, err := url.Parse(dsn)
		if err != nil {
			return "", errors.New("invalid PostgreSQL URL")
		}
		q := url.Values{}
		if password != "" {
			q.Set("password", password)
		}
		if sslPassword != "" {
			q.Set("sslpassword", sslPassword)
		}
		added := q.Encode()
		if u.RawQuery != "" {
			added += "&" + u.RawQuery
		}
		u.RawQuery = added
		return u.String(), nil
	}
	quote := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	var prefix string
	if password != "" {
		prefix += "password='" + quote.Replace(password) + "' "
	}
	if sslPassword != "" {
		prefix += "sslpassword='" + quote.Replace(sslPassword) + "' "
	}
	return prefix + dsn, nil
}

func isDSNURL(s string) bool {
	return strings.HasPrefix(s, "postgres://") || strings.HasPrefix(s, "postgresql://")
}

const dsnSpace = " \t\n\r\v\f"

func splitKeywordParameter(dsn, parameter string) (stripped, value string, ok bool, err error) {
	var keep []string
	err = walkKeywords(dsn, true, func(key, v, raw string) error {
		if key != parameter && strings.EqualFold(key, parameter) {
			return errors.New("DSN password parameter names must be lowercase")
		}
		if key == parameter {
			value, ok = v, true
		} else {
			keep = append(keep, raw)
		}
		return nil
	})
	if err != nil {
		return "", "", false, err
	}
	if !ok {
		return dsn, "", false, nil
	}
	return strings.Join(keep, " "), value, true, nil
}

func walkKeywords(dsn string, strict bool, visit func(key, value, raw string) error) error {
	for s := strings.TrimLeft(dsn, dsnSpace); s != ""; s = strings.TrimLeft(s, dsnSpace) {
		start := s
		key, val, found := strings.Cut(s, "=")
		key = strings.TrimRight(key, dsnSpace)
		if !found || key == "" || (strict && !validDSNKeyword(key)) {
			return errors.New("invalid DSN keyword assignment")
		}
		v, rest, err := readKeywordValue(strings.TrimLeft(val, dsnSpace), strict)
		if err != nil {
			return err
		}
		if err := visit(key, v, start[:len(start)-len(rest)]); err != nil {
			return err
		}
		s = rest
	}
	return nil
}

func validDSNKeyword(key string) bool {
	return !strings.ContainsFunc(key, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '.'
	})
}

func readKeywordValue(s string, strict bool) (value, rest string, err error) {
	quoted := strings.HasPrefix(s, "'")
	i := 0
	if quoted {
		i++
	}
	start := i
	for ; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\\':
			i++
			if i == len(s) {
				return "", "", errors.New("unterminated escape in DSN")
			}

		case quoted && c == '\'':
			if strict && i+1 < len(s) && !strings.ContainsRune(dsnSpace, rune(s[i+1])) {
				return "", "", errors.New("expected whitespace after quoted DSN value")
			}
			return unescapeKeyword(s[start:i]), s[i+1:], nil
		case !quoted && strings.ContainsRune(dsnSpace, rune(c)):
			return unescapeKeyword(s[start:i]), s[i:], nil
		}
	}
	if quoted {
		return "", "", errors.New("unterminated quoted value in DSN")
	}
	return unescapeKeyword(s[start:]), "", nil
}

// Match the daemon's reader: only doubled backslashes and escaped quotes
// are unescaped, in that order.
func unescapeKeyword(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, `\\`, `\`), `\'`, `'`)
}
