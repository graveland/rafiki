// SPDX-License-Identifier: Apache-2.0

package push

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/multigres/testkit/assert"
)

func keys(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey, *ecdh.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	assert.NewAborting(t).NoError(err)
	phone, err := ecdh.X25519().GenerateKey(rand.Reader)
	assert.NewAborting(t).NoError(err)
	return pub, priv, phone
}

func TestSealedMessageOpensOnlyForItsPhoneAndPermit(t *testing.T) {
	c := assert.NewAborting(t)
	pub, priv, phone := keys(t)
	m := Message{Kind: KindQuestion, Time: 1, Title: "Merge?", Body: "a <b> & c", ID: "q_1", Open: 2}
	sealed, err := Seal(priv, phone.PublicKey().Bytes(), "p1", m)
	c.NoError(err)

	got, err := Open(pub, phone, "p1", sealed)
	c.NoError(err)
	m.Version = MessageVersion
	c.EqDeep(m, got)

	_, err = Open(pub, phone, "p2", sealed)
	c.True(err != nil, "another permit")
	otherPub, _, otherPhone := keys(t)
	_, err = Open(pub, otherPhone, "p1", sealed)
	c.True(err != nil, "another phone")
	_, err = Open(otherPub, phone, "p1", sealed)
	c.True(err != nil, "another server")
}

func TestSealedMessagesHaveOneSizeAndFitAPush(t *testing.T) {
	c := assert.NewAborting(t)
	pub, priv, phone := keys(t)
	ids := make([]string, 40)
	for i := range ids {
		ids[i] = "q_01MAWVEM3DNRRSA6F5FVSXM92W"
	}
	short, err := Seal(priv, phone.PublicKey().Bytes(), "p", Message{Kind: KindTest})
	c.NoError(err)
	// Quotes and control characters grow when they are encoded.
	for _, body := range []string{strings.Repeat("ä", 9000), strings.Repeat("\"\n\x01", 9000), strings.Repeat("🦦", 9000)} {
		sealed, err := Seal(priv, phone.PublicKey().Bytes(), "p", Message{
			Kind: KindQuestion, Title: strings.Repeat("\"", 200), Body: body, Agent: strings.Repeat("é", 300), Also: ids, Closed: ids,
		})
		c.NoError(err)
		c.Eq(len(short), len(sealed))
		got, err := Open(pub, phone, "p", sealed)
		c.NoError(err)
		c.True(utf8.ValidString(got.Body) && strings.HasSuffix(got.Body, "…"), "body is cut at a character")
		c.True(len(got.Body) > 100, "some of the body is left: %d", len(got.Body))
		c.Eq(MaxIDs, len(got.Also))
	}
	c.True(base64.StdEncoding.EncodedLen(len(short)) < 3900, "leaves room for the rest of the push")
}

func TestValidMessageKey(t *testing.T) {
	c := assert.NewCollecting(t)
	_, _, phone := keys(t)
	c.NoError(ValidMessageKey(phone.PublicKey().Bytes()))
	c.True(ValidMessageKey(make([]byte, 31)) != nil, "wrong length")
	c.True(ValidMessageKey(make([]byte, 32)) != nil, "low order")
}

func TestParseRelays(t *testing.T) {
	c := assert.NewCollecting(t)
	got, err := ParseRelays(" https://a.example/, https://a.example,http://127.0.0.1:81,,")
	c.NoError(err)
	c.EqDeep([]string{"https://a.example", "http://127.0.0.1:81"}, got)
	got, err = ParseRelays("")
	c.NoError(err)
	c.Eq(0, len(got))
	for _, bad := range []string{"a.example", "http://a.example", "https://a.example/x", "https://u:p@a.example", "https://a.example?x=1", "ftp://127.0.0.1"} {
		_, err := ParseRelays(bad)
		c.True(err != nil, "%s is refused", bad)
	}
}

func TestRelayPushIsSignedAndAnswersAreSorted(t *testing.T) {
	c := assert.NewAborting(t)
	pub, priv, _ := keys(t)
	var status int
	var answer, after string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sig, _ := base64.StdEncoding.DecodeString(r.Header.Get("Rafiki-Relay-Signature"))
		var got map[string]any
		if json.Unmarshal(body, &got) != nil || r.URL.Path != "/v1/push" || r.UserAgent() != "rafikid/1.2.3" ||
			!ed25519.Verify(pub, append([]byte("rafiki-relay push v1\n"), body...), sig) ||
			got["count"] != float64(0) || got["expires_in"] != float64(60) || len(got["nonce"].(string)) != 32 {
			t.Errorf("request: %s", body)
		}
		if after != "" {
			w.Header().Set("Retry-After", after)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	defer srv.Close()
	zero := 0
	send := func(s int, a, wait string) error {
		status, answer, after = s, a, wait
		return NewRelay(priv, "1.2.3").Push(t.Context(), srv.URL, Request{
			Permit: "p", Kind: RequestCount, Count: &zero, ExpiresIn: time.Minute,
		})
	}
	c.NoError(send(200, "{}", ""))
	c.True(errors.Is(send(410, `{"error":"permit_gone"}`, ""), ErrGone), "the relay's 410")
	c.True(!errors.Is(send(410, "gone", ""), ErrGone), "a 410 of something else")

	var retry *RetryError
	c.True(errors.As(send(429, `{"error":"too_many"}`, "7"), &retry), "429 is retried")
	c.Eq(7*time.Second, retry.After)
	c.True(errors.As(send(503, "", "999999"), &retry), "503 is retried")
	c.Eq(maxRetryAfter, retry.After)
	for _, s := range []int{302, 400, 403, 409, 413} {
		c.True(!errors.As(send(s, `{"error":"x"}`, ""), new(*RetryError)), "%d is not retried", s)
	}
	srv.Close()
	c.True(errors.As(NewRelay(priv, "1").Push(t.Context(), srv.URL, Request{}), &retry), "no connection is retried")
}

// The client and the app-facing handlers use this package.
func TestPushDoesNotLinkPostgres(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "go.graveland.dev/rafiki/pkg/push").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	if strings.Contains(string(out), "github.com/jackc/pgx") {
		t.Error("pkg/push links pgx; database code belongs in pkg/pushdb")
	}
}
