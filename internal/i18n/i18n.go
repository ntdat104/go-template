// Package i18n resolves localized messages for error codes.
//
// Catalogs are embedded JSON files (locales/<lang>.json) mapping code -> message.
// Messages use SLF4J-style "{}" placeholders, filled in order by the given args.
package i18n

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"

	"golang.org/x/text/language"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

//go:embed locales/*.json
var localesFS embed.FS

// Default is used when the request has no (supported) Accept-Language.
var Default = language.English

var (
	supported = []language.Tag{language.English, language.Vietnamese}
	matcher   = language.NewMatcher(supported)
	catalogs  = mustLoad()
)

func mustLoad() map[string]map[string]string {
	out := make(map[string]map[string]string, len(supported))
	for _, tag := range supported {
		base, _ := tag.Base()
		raw, err := localesFS.ReadFile(path.Join("locales", base.String()+".json"))
		if err != nil {
			panic(fmt.Errorf("i18n: load %s: %w", base, err))
		}
		m := map[string]string{}
		if err := json.Unmarshal(raw, &m); err != nil {
			panic(fmt.Errorf("i18n: parse %s: %w", base, err))
		}
		out[base.String()] = m
	}
	return out
}

// Match picks the best supported language from an Accept-Language header value.
func Match(acceptLanguage string) language.Tag {
	if acceptLanguage == "" {
		return Default
	}
	tags, _, err := language.ParseAcceptLanguage(acceptLanguage)
	if err != nil || len(tags) == 0 {
		return Default
	}
	_, idx, conf := matcher.Match(tags...)
	if conf == language.No {
		return Default
	}
	return supported[idx]
}

// Message renders the message of code in the language stored in ctx.
// Falls back to the default language, then to the numeric code itself.
func Message(ctx context.Context, code apperr.Code, args ...any) string {
	return MessageIn(requestctx.Language(ctx, Default), code, args...)
}

func MessageIn(tag language.Tag, code apperr.Code, args ...any) string {
	key := strconv.Itoa(int(code))
	base, _ := tag.Base()
	msg, ok := catalogs[base.String()][key]
	if !ok {
		defBase, _ := Default.Base()
		if msg, ok = catalogs[defBase.String()][key]; !ok {
			msg = key
		}
	}
	return format(msg, args)
}

// format replaces each "{}" with the next arg, like SLF4J's MessageFormatter.
func format(pattern string, args []any) string {
	if len(args) == 0 || !strings.Contains(pattern, "{}") {
		return pattern
	}
	var b strings.Builder
	i := 0
	for {
		idx := strings.Index(pattern, "{}")
		if idx < 0 || i >= len(args) {
			b.WriteString(pattern)
			return b.String()
		}
		b.WriteString(pattern[:idx])
		fmt.Fprint(&b, args[i])
		pattern = pattern[idx+2:]
		i++
	}
}
