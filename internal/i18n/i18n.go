package i18n

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/pkg/errors"
	"golang.org/x/text/language"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

//go:embed locales/*.json
var localesFS embed.FS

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
			panic(errors.Wrapf(err, "i18n: load %s", base))
		}
		m := map[string]string{}
		if err := json.Unmarshal(raw, &m); err != nil {
			panic(errors.Wrapf(err, "i18n: parse %s", base))
		}
		out[base.String()] = m
	}
	return out
}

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
