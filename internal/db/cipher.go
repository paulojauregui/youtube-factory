package db

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"strings"
)

// TokenCipher encrypts and decrypts OAuth token payloads with AES-256-GCM.
//
// Pre-conditions: the zero value is not usable; construct via
// NewTokenCipher or NewTokenCipherFromBase64.
// Post-conditions: the key is a defensive copy that callers cannot mutate, and
// randReader supplies nonce entropy (crypto/rand.Reader by default, swappable
// inside this package for deterministic failure injection in tests).
type TokenCipher struct {
	key        []byte
	randReader io.Reader
}

// NewTokenCipher builds a TokenCipher from a raw 32-byte key.
//
// Pre-conditions: len(key) == AES256KeyLength (32).
// Post-conditions:
//   - Returns ErrInvalidKey (wrapped) when the length is wrong; key contents
//     are never echoed in the error.
//   - The stored key is a defensive copy, so later caller mutation of key has
//     no effect on the cipher.
func NewTokenCipher(key []byte) (*TokenCipher, error) {
	if len(key) != AES256KeyLength {
		return nil, fmt.Errorf("%w: expected %d bytes", ErrInvalidKey, AES256KeyLength)
	}
	copied := make([]byte, len(key))
	copy(copied, key)
	return &TokenCipher{key: copied, randReader: rand.Reader}, nil
}

// NewTokenCipherFromBase64 builds a TokenCipher from a standard-base64 encoded
// 32-byte key such as the value supplied in OAUTH_ENC_KEY.
//
// Pre-conditions: b64Key is standard base64 (padded) decoding to exactly
// AES256KeyLength bytes; surrounding whitespace is tolerated.
// Post-conditions: returns ErrInvalidKey (wrapped) on decoding or length
// failure without echoing the secret input.
func NewTokenCipherFromBase64(b64Key string) (*TokenCipher, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64Key))
	if err != nil {
		return nil, fmt.Errorf("%w: base64 decode failed", ErrInvalidKey)
	}
	if len(raw) != AES256KeyLength {
		return nil, fmt.Errorf("%w: decoded length %d", ErrInvalidKey, len(raw))
	}
	return NewTokenCipher(raw)
}

// Encrypt seals plaintext with AES-256-GCM under a fresh random nonce.
//
// Pre-conditions: c != nil and len(plaintext) > 0.
// Post-conditions:
//   - nonce has exactly GCMNonceLength bytes and is drawn from c.randReader.
//   - ciphertext authenticates plaintext together with aad; reusing the same
//     cipher on identical plaintext yields distinct nonces.
//   - Entropy failures return ErrDecryptFailed-free wrapped errors, never
//     partial ciphertext.
func (c *TokenCipher) Encrypt(plaintext, aad []byte) ([]byte, []byte, error) {
	if c == nil {
		return nil, nil, fmt.Errorf("%w: nil cipher", ErrInvalidInput)
	}
	if len(plaintext) == 0 {
		return nil, nil, fmt.Errorf("%w: empty plaintext", ErrInvalidInput)
	}
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(c.randReader, nonce); err != nil {
		return nil, nil, fmt.Errorf("db: nonce generation failed: %w", err)
	}
	return gcm.Seal(nil, nonce, plaintext, aad), nonce, nil
}

// Decrypt authenticates and opens an AES-256-GCM ciphertext.
//
// Pre-conditions: c != nil, len(nonce) == GCMNonceLength and
// len(ciphertext) >= gcm.Overhead().
// Post-conditions: returns the exact plaintext on success; returns
// ErrDecryptFailed (wrapped) for bad nonce length, undersized ciphertext, or
// any authentication failure (tampered ciphertext, wrong key, wrong nonce or
// wrong AAD). No plaintext is ever included in error text.
func (c *TokenCipher) Decrypt(ciphertext, nonce, aad []byte) ([]byte, error) {
	if c == nil {
		return nil, fmt.Errorf("%w: nil cipher", ErrInvalidInput)
	}
	if len(nonce) != GCMNonceLength {
		return nil, fmt.Errorf("%w: nonce length %d", ErrDecryptFailed, len(nonce))
	}
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	if len(ciphertext) < gcm.Overhead() {
		return nil, fmt.Errorf("%w: ciphertext shorter than tag", ErrDecryptFailed)
	}
	plaintext, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("%w: authentication failed", ErrDecryptFailed)
	}
	return plaintext, nil
}

// channelTokenAAD binds channel_oauth_tokens ciphertexts to their owning
// channel id.
//
// Pre-conditions: channelID is the channel that owns the token row.
// Post-conditions: returns the deterministic bytes "channel:<channelID>";
// decrypting under a different channel id always fails authentication.
func channelTokenAAD(channelID int64) []byte {
	return []byte(fmt.Sprintf("channel:%d", channelID))
}
