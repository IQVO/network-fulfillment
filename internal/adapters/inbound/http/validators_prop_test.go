package http

import (
	"testing"

	"pgregory.net/rapid"
)

// TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters (0x21..0x7e, no space) are valid; one longer
// than 128, or any key holding a space, a control, DEL or non-ASCII byte anywhere, is not. (The empty key is
// rejected earlier, by checkIdempotencyKey, as "required".)
func TestIdempotencyKeyShapeProp(t *testing.T) {
	var visible []rune
	for c := rune(0x21); c <= 0x7e; c++ {
		visible = append(visible, c)
	}
	chars := rapid.RuneFrom(visible)
	rapid.Check(t, func(t *rapid.T) {
		valid := rapid.StringOfN(chars, 1, maxIdempotencyKeyLen, -1).Draw(t, "valid")
		if !validIdempotencyKey(valid) {
			t.Fatalf("%q must be valid", valid)
		}
		if k := valid + rapid.StringOfN(chars, maxIdempotencyKeyLen, maxIdempotencyKeyLen+5, -1).Draw(t, "tail"); validIdempotencyKey(k) {
			t.Fatalf("a %d-byte key must be invalid", len(k))
		}
		bad := rapid.RuneFrom([]rune{0x00, 0x09, 0x0a, ' ', 0x1f, 0x7f, 0x80, 'é', '界'}).Draw(t, "bad")
		cut := rapid.IntRange(0, len(valid)).Draw(t, "cut")
		if k := valid[:cut] + string(bad) + valid[cut:]; len(k) <= maxIdempotencyKeyLen && validIdempotencyKey(k) {
			t.Fatalf("%q carries %U and must be invalid", k, bad)
		}
	})
}

// propUnreserved is the RFC 3986 unreserved set: letters, digits, '-', '.', '_' and '~'.
func propUnreserved(c rune) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~'
}

// TestPurchaseOrderNumberShapeProp: a purchase-order number is valid exactly when it is 1..128 characters, each
// a letter, a digit, '-', '.', '_' or '~' (RFC 3986 unreserved); a path separator, a percent-escape, a space, a
// control or non-ASCII byte anywhere, the empty string or one byte too many is not.
func TestPurchaseOrderNumberShapeProp(t *testing.T) {
	var unreserved []rune
	for c := rune(0); c < 0x80; c++ {
		if propUnreserved(c) {
			unreserved = append(unreserved, c)
		}
	}
	chars := rapid.RuneFrom(unreserved)
	rapid.Check(t, func(t *rapid.T) {
		valid := rapid.StringOfN(chars, 1, maxPurchaseOrderNumberLength, -1).Draw(t, "valid")
		if !validPurchaseOrderNumber(valid) {
			t.Fatalf("%q must be valid", valid)
		}
		if k := valid + rapid.StringOfN(chars, maxPurchaseOrderNumberLength, maxPurchaseOrderNumberLength+3, -1).Draw(t, "tail"); validPurchaseOrderNumber(k) {
			t.Fatalf("a %d-byte number must be invalid", len(k))
		}
		if validPurchaseOrderNumber("") {
			t.Fatal("the empty number must be invalid")
		}
		bad := rapid.RuneFrom([]rune{'/', '\\', '%', ' ', '?', '#', 0x00, 0x7f, 'é', '界', ':', '+', '*'}).Draw(t, "bad")
		cut := rapid.IntRange(0, len(valid)).Draw(t, "cut")
		if k := valid[:cut] + string(bad) + valid[cut:]; validPurchaseOrderNumber(k) {
			t.Fatalf("%q carries %q and must be invalid", k, bad)
		}
	})
}

// FuzzValidPurchaseOrderNumber: the validator agrees with its definition on any string and never panics.
func FuzzValidPurchaseOrderNumber(f *testing.F) {
	for _, s := range []string{"", "PO-7f3c", "a/b", "%41", "a b", "é", "~._-"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want := s != "" && len(s) <= maxPurchaseOrderNumberLength
		for _, r := range s {
			want = want && propUnreserved(r)
		}
		if got := validPurchaseOrderNumber(s); got != want {
			t.Fatalf("validPurchaseOrderNumber(%q) = %v, want %v", s, got, want)
		}
	})
}
