package link

import (
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ExampleDecode() {
	target, err := Decode("aHR0cHM6Ly9zb21lLWJ1c2luZXNzLmNvbS9teS1hd2Vzb21lLXByb2R1Y3Q")
	fmt.Println(target, err)

	_, err = Decode("amF2YXNjcmlwdDphbGVydCgxKQ")
	fmt.Println(err)
	// Output:
	// https://some-business.com/my-awesome-product <nil>
	// link scheme must be http or https
}

func TestDecode_ValidInAllEncodings(t *testing.T) {
	targets := []string{
		"https://some-business.com/my-awesome-product",
		"http://example.com",
		"HTTPS://EXAMPLE.COM/Path",
		"https://example.com:8443/a/b?x=1&y=2#frag",
		// Produces '+' and '/' in standard base64 and '-' and '_' in the URL alphabet.
		"https://example.com/?q=???>>>",
		"https://example.com/привіт",
	}

	for index, targetText := range targets {
		for name, encoded := range allEncodings(targetText) {
			t.Run(fmt.Sprintf("url%d/%s", index, name), func(t *testing.T) {
				got, err := Decode(encoded)
				require.NoError(t, err)

				want, err := url.Parse(targetText)
				require.NoError(t, err)
				assert.Equal(t, want.String(), got.String())
			})
		}
	}
}

func TestDecode_TestInputReallyContainsSpecialCharacters(t *testing.T) {
	// Guards the test above: the tricky URL must really produce the risky characters.
	raw := []byte("https://example.com/?q=???>>>")

	assert.True(t, strings.ContainsAny(base64.RawStdEncoding.EncodeToString(raw), "+/"))
	assert.True(t, strings.ContainsAny(base64.RawURLEncoding.EncodeToString(raw), "-_"))
}

func TestDecode_ReturnsParsedParts(t *testing.T) {
	encoded := encodeBase64URL("https://some-business.com/my-awesome-product")

	got, err := Decode(encoded)

	require.NoError(t, err)
	assert.Equal(t, "https", got.Scheme)
	assert.Equal(t, "some-business.com", got.Host)
	assert.Equal(t, "/my-awesome-product", got.Path)
}

func TestDecode_Errors(t *testing.T) {
	validEncoded := encodeBase64URL("https://example.com/")
	testCases := []struct {
		name string
		raw  string
		want error
	}{
		{"empty", "", ErrEmpty},
		{"not base64", "!!!not-base64!!!", ErrInvalidEncoding},
		{"mixed alphabets", "ab+c-d_e/f", ErrInvalidEncoding},
		{"too much padding", "YWJj===", ErrInvalidEncoding},
		{"padding with wrong length", "YWJjZA=", ErrInvalidEncoding},
		{"non-zero trailing bits", "YR", ErrInvalidEncoding},
		{"javascript scheme", encodeBase64URL("javascript:alert(1)"), ErrUnsupportedScheme},
		{"data scheme", encodeBase64URL("data:text/html;base64,PGgxPg=="), ErrUnsupportedScheme},
		{"ftp scheme", encodeBase64URL("ftp://example.com/file"), ErrUnsupportedScheme},
		{"no scheme", encodeBase64URL("example.com/path"), ErrUnsupportedScheme},
		{"no host", encodeBase64URL("https:///path"), ErrMissingHost},
		{"opaque url", encodeBase64URL("https:example.com"), ErrMissingHost},
		{"credentials", encodeBase64URL("https://user:pass@example.com/"), ErrUserInfo},
		{"space in url", encodeBase64URL("https://example.com/a b"), ErrInvalidURL},
		{"newline in url", encodeBase64URL("https://example.com/a\nb"), ErrInvalidURL},
		{"invalid utf8", encodeBase64URL("https://example.com/\xff"), ErrInvalidURL},
		{"newline inside base64", validEncoded[:8] + "\n" + validEncoded[8:], ErrInvalidEncoding},
		{"carriage return at end", validEncoded + "\r", ErrInvalidEncoding},
		{"backslash instead of slashes", encodeBase64URL(`https:\\example.com`), ErrInvalidURL},
		{"backslash in host", encodeBase64URL(`https://example.com\.evil.com/`), ErrInvalidURL},
		{"backslash in path", encodeBase64URL(`https://example.com/a\b`), ErrInvalidURL},
		{"url too long", encodeBase64URL("https://example.com/" + strings.Repeat("a", MaxURLLength)), ErrTooLong},
		{"encoded value too long", strings.Repeat("A", maxEncodedLength+1), ErrTooLong},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := Decode(testCase.raw)

			require.ErrorIs(t, err, testCase.want)
			assert.Nil(t, got)
		})
	}
}

func TestDecode_ExactlyMaxLengthIsAccepted(t *testing.T) {
	prefix := "https://example.com/"
	targetText := prefix + strings.Repeat("a", MaxURLLength-len(prefix))
	require.Len(t, targetText, MaxURLLength)

	got, err := Decode(encodeBase64URL(targetText))

	require.NoError(t, err)
	assert.Equal(t, targetText, got.String())
}

// FuzzDecode checks that whatever Decode accepts is a safe redirect target.
func FuzzDecode(f *testing.F) {
	f.Add("aHR0cHM6Ly9zb21lLWJ1c2luZXNzLmNvbS9teS1hd2Vzb21lLXByb2R1Y3Q")
	f.Add("aHR0cHM6Ly9leGFtcGxlLmNvbS8_cT0_Pz8-Pj4=")
	f.Add("amF2YXNjcmlwdDphbGVydCgxKQ")
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		target, err := Decode(raw)
		if err != nil {
			return
		}

		result := target.String()
		isSafe := (target.Scheme == "http" || target.Scheme == "https") &&
			target.Hostname() != "" &&
			target.User == nil &&
			!strings.ContainsAny(result, " \\\r\n\t") &&
			len(result) <= 4*MaxURLLength
		if !isSafe {
			t.Fatalf("unsafe result %q for input %q", result, raw)
		}
	})
}

// FuzzDecodeEncodings checks that every base64 form of one URL decodes the same way.
func FuzzDecodeEncodings(f *testing.F) {
	f.Add("https://some-business.com/my-awesome-product")
	f.Add("https://example.com/?q=???>>>")
	f.Add("ftp://example.com")

	f.Fuzz(func(t *testing.T, targetText string) {
		forms := allEncodings(targetText)
		want, wantErr := Decode(forms["std padded"])

		for name, encoded := range forms {
			got, err := Decode(encoded)
			if (err == nil) != (wantErr == nil) {
				t.Fatalf("form %q disagrees on %q: %v vs %v", name, targetText, wantErr, err)
			}
			if err == nil && got.String() != want.String() {
				t.Fatalf("form %q decodes %q differently: %q vs %q", name, targetText, want, got)
			}
		}
	})
}

func encodeBase64URL(text string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

// allEncodings returns every base64 form of the text, including '+' mangled into a space.
func allEncodings(text string) map[string]string {
	raw := []byte(text)

	return map[string]string{
		"std padded":    base64.StdEncoding.EncodeToString(raw),
		"std raw":       base64.RawStdEncoding.EncodeToString(raw),
		"url padded":    base64.URLEncoding.EncodeToString(raw),
		"url raw":       base64.RawURLEncoding.EncodeToString(raw),
		"plus as space": strings.ReplaceAll(base64.RawStdEncoding.EncodeToString(raw), "+", " "),
	}
}
