// Package link decodes and validates the target link carried in a tracking URL.
package link

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode/utf8"
)

// MaxURLLength is the maximum decoded URL length (common safe limit; old browsers cap near 2083).
const MaxURLLength = 2048

const (
	maxPaddingLength  = 2
	base64BlockLength = 4
	asciiDelete       = 0x7f
)

// maxEncodedLength is the length of a padded standard base64 string for MaxURLLength bytes.
var maxEncodedLength = base64.StdEncoding.EncodedLen(MaxURLLength)

var (
	standardEncoding = base64.RawStdEncoding.Strict()
	urlEncoding      = base64.RawURLEncoding.Strict()
)

// Errors returned by Decode; compare them with errors.Is.
var (
	ErrEmpty             = errors.New("link is empty")
	ErrTooLong           = errors.New("link is too long")
	ErrInvalidEncoding   = errors.New("link is not valid base64")
	ErrInvalidURL        = errors.New("decoded link is not a valid URL")
	ErrUnsupportedScheme = errors.New("link scheme must be http or https")
	ErrMissingHost       = errors.New("link has no host")
	ErrUserInfo          = errors.New("link must not contain credentials")
)

// Decode turns the base64 "link" value into a validated target URL.
// It accepts both alphabets, with or without padding, and rejects anything ambiguous.
func Decode(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, ErrEmpty
	}
	if len(raw) > maxEncodedLength {
		return nil, ErrTooLong
	}

	decoded, err := decodeBase64(raw)
	if err != nil {
		return nil, err
	}
	if len(decoded) > MaxURLLength {
		return nil, ErrTooLong
	}

	return parseTarget(decoded)
}

func decodeBase64(raw string) ([]byte, error) {
	// The base64 decoder silently skips line breaks, so reject them explicitly.
	if strings.ContainsAny(raw, "\r\n") {
		return nil, ErrInvalidEncoding
	}

	// Query parsing turns '+' into a space. A space is never valid base64,
	// so restoring it is safe and not a guess.
	normalized := strings.ReplaceAll(raw, " ", "+")

	unpadded := strings.TrimRight(normalized, "=")
	paddingLength := len(normalized) - len(unpadded)
	if !hasValidPadding(normalized, paddingLength) {
		return nil, ErrInvalidEncoding
	}

	hasStandardAlphabet := strings.ContainsAny(unpadded, "+/")
	hasURLAlphabet := strings.ContainsAny(unpadded, "-_")
	if hasStandardAlphabet && hasURLAlphabet {
		// Mixed alphabets mean the value was damaged or built incorrectly.
		return nil, ErrInvalidEncoding
	}

	encoding := standardEncoding
	if hasURLAlphabet {
		encoding = urlEncoding
	}

	decoded, err := encoding.DecodeString(unpadded)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidEncoding, err)
	}

	return decoded, nil
}

// hasValidPadding reports whether the optional '=' padding matches the encoded length.
func hasValidPadding(encoded string, paddingLength int) bool {
	if paddingLength == 0 {
		return true
	}

	return paddingLength <= maxPaddingLength && len(encoded)%base64BlockLength == 0
}

func parseTarget(decoded []byte) (*url.URL, error) {
	if !utf8.Valid(decoded) || containsForbiddenCharacter(decoded) {
		return nil, ErrInvalidURL
	}

	target, err := url.Parse(string(decoded))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidURL, err)
	}
	if target.Scheme != "http" && target.Scheme != "https" {
		return nil, ErrUnsupportedScheme
	}
	if target.Hostname() == "" {
		return nil, ErrMissingHost
	}
	if target.User != nil {
		return nil, ErrUserInfo
	}

	return target, nil
}

// containsForbiddenCharacter reports spaces, control characters and backslashes (browsers read '\' as '/').
func containsForbiddenCharacter(decoded []byte) bool {
	for _, character := range decoded {
		isSpaceOrControl := character <= ' ' || character == asciiDelete
		if isSpaceOrControl || character == '\\' {
			return true
		}
	}

	return false
}
