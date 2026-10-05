package i18n

import (
	"context"
	"testing"

	"golang.org/x/text/language"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

func TestMatch(t *testing.T) {
	cases := map[string]language.Tag{
		"":                        language.English,
		"vi":                      language.Vietnamese,
		"vi-VN,vi;q=0.9,en;q=0.8": language.Vietnamese,
		"fr-FR":                   language.English,
		"garbage;;":               language.English,
	}
	for in, want := range cases {
		if got := Match(in); got != want {
			t.Errorf("Match(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestMessage(t *testing.T) {
	ctx := requestctx.WithLanguage(context.Background(), language.Vietnamese)
	if got := Message(ctx, apperr.MissingRequestParam, "status"); got != "Thiếu request param 'status'" {
		t.Fatalf("unexpected vi message %q", got)
	}
	if got := MessageIn(language.English, apperr.MissingRequestParam, "status"); got != "Missing request param 'status'" {
		t.Fatalf("got %q", got)
	}
	if got := MessageIn(language.English, apperr.Code(1234567)); got != "1234567" {
		t.Fatalf("unknown code should fall back to the code, got %q", got)
	}
}

func TestFormat(t *testing.T) {
	if got := format("a {} b {} c {}", []any{1, "x"}); got != "a 1 b x c {}" {
		t.Fatalf("got %q", got)
	}
}
