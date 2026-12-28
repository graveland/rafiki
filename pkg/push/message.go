// SPDX-License-Identifier: Apache-2.0

package push

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hpke"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"
)

// MessageVersion is the version of Message. An app ignores fields it does not
// know, so a new field does not raise it.
const MessageVersion = 1

const (
	// plainSize is the size every message is padded to, so that its length says
	// nothing. Apple allows 4096 bytes for a whole push, in which the encrypted
	// message is base64.
	plainSize = 2816
	headSize  = ed25519.SignatureSize + 2
	maxJSON   = plainSize - headSize

	maxAgentBytes = 80
	maxTitleBytes = 400
	// MaxIDs is how many IDs Also and Closed can hold each, so that they leave
	// room for the text.
	MaxIDs = 15

	infoPrefix      = "rafiki push v1\n"
	signaturePrefix = "rafiki push message v1\n"
)

// Message is the text of a push, as the app reads it.
type Message struct {
	Version int   `json:"v"`
	Time    int64 `json:"time"` // seconds since 1970
	Kind    Kind  `json:"kind"`
	// Title and Body are what the agent wrote. Body is markdown and can be cut;
	// the record has all of it.
	Title string `json:"title,omitempty"`
	Body  string `json:"body,omitempty"`
	// Agent is the name of the agent and AgentID its ID.
	Agent   string `json:"agent,omitempty"`
	AgentID string `json:"agent_id,omitempty"`
	// ID is the record to open, and Also are more records of the same agent that
	// this one notification stands for.
	ID   string   `json:"id,omitempty"`
	Also []string `json:"also,omitempty"`
	// Open is how many things wait on this server.
	Open int `json:"open,omitempty"`
	// Closed are records whose notifications should go away.
	Closed []string `json:"closed,omitempty"`
}

// encode returns m as JSON of at most maxJSON bytes. It cuts the body until the
// message fits.
func (m Message) encode() ([]byte, error) {
	m.Version = MessageVersion
	m.Agent = cut(m.Agent, maxAgentBytes)
	m.Title = cut(m.Title, maxTitleBytes)
	m.Also = m.Also[:min(len(m.Also), MaxIDs)]
	m.Closed = m.Closed[:min(len(m.Closed), MaxIDs)]
	// A character can grow when it is encoded, so the length that fits is searched.
	body := cut(m.Body, maxJSON)
	var fits []byte
	for low, high := 0, len(body); low <= high; {
		mid := (low + high + 1) / 2
		m.Body = cut(body, mid)
		data, err := m.json()
		if err != nil {
			return nil, err
		}
		if len(data) <= maxJSON {
			fits, low = data, mid+1
		} else {
			high = mid - 1
		}
	}
	if fits == nil {
		return nil, errors.New("push: message does not fit")
	}
	return fits, nil
}

func (m Message) json() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, fmt.Errorf("push: encode message: %w", err)
	}
	return buf.Bytes(), nil
}

// cut shortens s to at most n bytes, the ellipsis included, without splitting a
// character.
func cut(s string, n int) string {
	const ellipsis = "…"
	if len(s) <= n {
		return s
	}
	n -= len(ellipsis)
	if n <= 0 {
		return ""
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + ellipsis
}

// Seal signs m with the key of the server and encrypts it for the phone that
// holds permit.
//
// The result is HPKE (RFC 9180) in base mode with X25519, HKDF-SHA256 and
// ChaCha20-Poly1305: the 32 bytes of the encapsulated key, then the ciphertext.
// Its info is "rafiki push v1", a line feed and the permit. Inside are the
// Ed25519 signature, the length of the JSON in two bytes (big endian), the JSON,
// and zeros up to a fixed size. The signature is over "rafiki push message v1",
// a line feed, the permit, a line feed and the JSON, so a message for one phone
// is not valid on another.
func Seal(server ed25519.PrivateKey, messageKey []byte, permit string, m Message) ([]byte, error) {
	body, err := m.encode()
	if err != nil {
		return nil, err
	}
	pub, err := publicKey(messageKey)
	if err != nil {
		return nil, err
	}
	plain := make([]byte, 0, plainSize)
	plain = append(plain, ed25519.Sign(server, signedText(permit, body))...)
	plain = binary.BigEndian.AppendUint16(plain, uint16(len(body)))
	plain = append(plain, body...)
	plain = plain[:plainSize]
	sealed, err := hpke.Seal(pub, hpke.HKDFSHA256(), hpke.ChaCha20Poly1305(), []byte(infoPrefix+permit), plain)
	if err != nil {
		return nil, fmt.Errorf("push: seal: %w", err)
	}
	return sealed, nil
}

// Open is what the app does with a sealed message. The daemon does not need it;
// it states the format in code and serves the tests.
func Open(server ed25519.PublicKey, messageKey *ecdh.PrivateKey, permit string, sealed []byte) (Message, error) {
	priv, err := hpke.NewDHKEMPrivateKey(messageKey)
	if err != nil {
		return Message{}, fmt.Errorf("push: message key: %w", err)
	}
	plain, err := hpke.Open(priv, hpke.HKDFSHA256(), hpke.ChaCha20Poly1305(), []byte(infoPrefix+permit), sealed)
	if err != nil {
		return Message{}, fmt.Errorf("push: open: %w", err)
	}
	if len(plain) < headSize {
		return Message{}, errors.New("push: message is too short")
	}
	size := int(binary.BigEndian.Uint16(plain[ed25519.SignatureSize:]))
	if size > len(plain)-headSize {
		return Message{}, errors.New("push: message has a wrong length")
	}
	body := plain[headSize : headSize+size]
	if !ed25519.Verify(server, signedText(permit, body), plain[:ed25519.SignatureSize]) {
		return Message{}, errors.New("push: message is not from this server")
	}
	var m Message
	if err := json.Unmarshal(body, &m); err != nil {
		return Message{}, fmt.Errorf("push: message: %w", err)
	}
	return m, nil
}

func signedText(permit string, body []byte) []byte {
	return append([]byte(signaturePrefix+permit+"\n"), body...)
}

// ValidMessageKey reports whether key can be used to encrypt a message.
func ValidMessageKey(key []byte) error {
	pub, err := publicKey(key)
	if err != nil {
		return err
	}
	// A key of low order is accepted when it is parsed and refused when it is used.
	if _, _, err := hpke.NewSender(pub, hpke.HKDFSHA256(), hpke.ChaCha20Poly1305(), nil); err != nil {
		return fmt.Errorf("push: message key: %w", err)
	}
	return nil
}

func publicKey(key []byte) (hpke.PublicKey, error) {
	k, err := ecdh.X25519().NewPublicKey(key)
	if err != nil {
		return nil, fmt.Errorf("push: message key: %w", err)
	}
	pub, err := hpke.NewDHKEMPublicKey(k)
	if err != nil {
		return nil, fmt.Errorf("push: message key: %w", err)
	}
	return pub, nil
}
