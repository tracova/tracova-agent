package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"regexp"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// parsed is what a line says about itself.
type parsed struct {
	severity plog.SeverityNumber // unspecified when it says nothing
	body     string
	trace    pcommon.TraceID
	span     pcommon.SpanID
	attrs    map[string]any
}

var (
	colours = regexp.MustCompile("\x1b\\[[0-9;?]*[A-Za-z]")

	// Where loggers write the level, the surest first. A word in the middle of
	// a sentence is none: "0 ERRORS found" is not an error.
	levels = []*regexp.Regexp{
		regexp.MustCompile(`(?i)(?:^|\s)(?:level|lvl|severity)="?([a-z]+)`),
		regexp.MustCompile(`(?:^|[\s\[(|])(TRACE|DEBUG|INFO|NOTICE|WARN|WARNING|ERROR|ERR|CRITICAL|FATAL|PANIC|LOG)(?:$|[\s\]):|])`),
		regexp.MustCompile(`\[(debug|info|notice|warn|warning|error|crit|alert|emerg)\]`),
		regexp.MustCompile(`<(Trace|Debug|Information|Notice|Warning|Error|Critical|Fatal)>`),
		regexp.MustCompile(`(?i)^(debug|info|warn|warning|error|fatal|panic): `),
	}
	crash       = regexp.MustCompile(`^(Traceback \(most recent call last\)|Exception in thread |goroutine \d+ \[)`)
	traceText   = regexp.MustCompile(`(?i)\btrace[_.-]?id"?\s*[=:]\s*"?([0-9a-f]{32})\b`)
	spanText    = regexp.MustCompile(`(?i)\bspan[_.-]?id"?\s*[=:]\s*"?([0-9a-f]{16})\b`)
	traceparent = regexp.MustCompile(`\b00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}\b`)
)

// parse reads the level, the message and the trace of a line: from its fields
// when it is JSON, else from where loggers usually write them.
func parse(text string) parsed {
	if t := strings.TrimSpace(text); strings.HasPrefix(t, "{") && strings.HasSuffix(t, "}") {
		if p, ok := parseJSON(t); ok {
			return p
		}
	}
	p := parsed{body: text}
	first, _, _ := strings.Cut(text, "\n")
	if len(first) > 200 { // a level stands at the start
		first = first[:200]
	}
	for _, re := range levels {
		if f := re.FindStringSubmatch(first); f != nil {
			if p.severity = severity(f[1]); p.severity != plog.SeverityNumberUnspecified {
				break
			}
		}
	}
	if p.severity == plog.SeverityNumberUnspecified && crash.MatchString(first) {
		p.severity = plog.SeverityNumberError
	}
	if f := traceparent.FindStringSubmatch(text); f != nil {
		p.setTrace(f[1])
		p.setSpan(f[2])
	} else if f := traceText.FindStringSubmatch(text); f != nil && p.setTrace(f[1]) {
		if f := spanText.FindStringSubmatch(text); f != nil {
			p.setSpan(f[1])
		}
	}
	return p
}

func parseJSON(text string) (parsed, bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber() // an id may be too long for a float
	var obj map[string]any
	if dec.Decode(&obj) != nil || obj == nil {
		return parsed{}, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return parsed{}, false
	}
	p := parsed{attrs: map[string]any{}}
	message := 0 // the rank of the key that gave the message
	for k, v := range obj {
		s, isText := v.(string)
		switch key := strings.ToLower(k); key {
		case "time", "ts", "timestamp", "@timestamp": // Docker says when
			continue
		case "level", "lvl", "severity", "levelname", "log.level":
			var sev plog.SeverityNumber
			if n, ok := v.(json.Number); ok {
				i, _ := n.Int64()
				sev = numbered(i)
			} else {
				sev = severity(s)
			}
			if sev != plog.SeverityNumberUnspecified {
				p.severity = sev
				continue
			}
		case "msg", "message", "event":
			// The best of them is the message, the others stay attributes.
			rank := map[string]int{"event": 1, "message": 2, "msg": 3}[key]
			if isText && s != "" && rank > message {
				if message > 0 {
					p.attrs[map[int]string{1: "event", 2: "message"}[message]] = p.body
				}
				p.body, message = colours.ReplaceAllString(s, ""), rank
				continue
			}
		case "trace_id", "traceid", "trace.id":
			if p.setTrace(s) {
				continue
			}
		case "span_id", "spanid", "span.id":
			if p.setSpan(s) {
				continue
			}
		}
		p.attrs[k] = plain(v)
	}
	if p.body == "" { // nothing is the message, so everything is
		p.body, p.attrs = text, nil
	}
	return p, true
}

// plain turns JSON's numbers into ones that pdata takes.
func plain(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		f, _ := t.Float64()
		return f
	case map[string]any:
		for k, x := range t {
			t[k] = plain(x)
		}
	case []any:
		for i, x := range t {
			t[i] = plain(x)
		}
	}
	return v
}

func (p *parsed) setTrace(s string) bool {
	var id [16]byte
	if b, err := hex.DecodeString(s); err != nil || len(b) != len(id) || bytes.Equal(b, id[:]) {
		return false
	} else {
		copy(id[:], b)
	}
	p.trace = id
	return true
}

func (p *parsed) setSpan(s string) bool {
	var id [8]byte
	if b, err := hex.DecodeString(s); err != nil || len(b) != len(id) || bytes.Equal(b, id[:]) {
		return false
	} else {
		copy(id[:], b)
	}
	p.span = id
	return true
}

func severity(name string) plog.SeverityNumber {
	switch strings.ToLower(name) {
	case "trace", "verbose":
		return plog.SeverityNumberTrace
	case "debug":
		return plog.SeverityNumberDebug
	case "info", "information", "notice", "log":
		return plog.SeverityNumberInfo
	case "warn", "warning":
		return plog.SeverityNumberWarn
	case "error", "err":
		return plog.SeverityNumberError
	case "fatal", "critical", "crit", "panic", "alert", "emerg", "emergency":
		return plog.SeverityNumberFatal
	}
	return plog.SeverityNumberUnspecified
}

// numbered reads the levels of pino and bunyan: 10 is trace, 60 is fatal.
func numbered(n int64) plog.SeverityNumber {
	switch {
	case n < 10 || n > 60:
		return plog.SeverityNumberUnspecified
	case n < 20:
		return plog.SeverityNumberTrace
	case n < 30:
		return plog.SeverityNumberDebug
	case n < 40:
		return plog.SeverityNumberInfo
	case n < 50:
		return plog.SeverityNumberWarn
	case n < 60:
		return plog.SeverityNumberError
	}
	return plog.SeverityNumberFatal
}
