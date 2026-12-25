package main

import (
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
)

const (
	aTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	aSpan  = "00f067aa0ba902b7"
)

func TestLevelsAsLoggersWriteThem(t *testing.T) {
	for line, want := range map[string]plog.SeverityNumber{
		`time="2026-12-25T09:00:00Z" level=warning msg="disk slow"`:                plog.SeverityNumberWarn,
		`[2026-12-25 09:02:18,695] INFO [GroupCoordinator 1]: ERROR count is 0`:    plog.SeverityNumberInfo,
		`2026-12-25 09:00:00.000 UTC [42] ERROR:  relation "x" does not exist`:     plog.SeverityNumberError,
		`2026-12-25 09:00:00.000 UTC [1] LOG:  database system is ready`:           plog.SeverityNumberInfo,
		`2026/12/25 09:00:00 [error] 31#31: *1 open() failed`:                      plog.SeverityNumberError,
		`2026.12.25 09:00:00.1 [ 77 ] {} <Error> executeQuery: Code: 62`:           plog.SeverityNumberError,
		`panic: runtime error: index out of range`:                                 plog.SeverityNumberFatal,
		`Traceback (most recent call last):`:                                       plog.SeverityNumberError,
		`10.0.0.1 - - "GET /errors HTTP/1.1" 200 41`:                               plog.SeverityNumberUnspecified,
		`compiled with 0 ERRORS found`:                                             plog.SeverityNumberUnspecified,
		`1:M 25 Dec 2026 09:02:15.195 * Background saving terminated with success`: plog.SeverityNumberUnspecified,
		`{"level":30,"msg":"pino"}`:                                                plog.SeverityNumberInfo,
		`{"level":"ERROR","msg":"slog"}`:                                           plog.SeverityNumberError,
		`{"@timestamp":"x","log.level":"warn","message":"ecs"}`:                    plog.SeverityNumberWarn,
	} {
		if got := parse(line).severity; got != want {
			t.Errorf("%s: %v, want %v", line, got, want)
		}
	}
}

func TestJSONLine(t *testing.T) {
	p := parse(`{"time":"2026-12-25T09:00:00Z","level":"INFO","msg":"paid","event":"order","trace_id":"` + aTrace + `","span_id":"` + aSpan + `","order":9007199254740993,"tags":["a",1.5]}`)
	if p.body != "paid" || p.trace.String() != aTrace || p.span.String() != aSpan {
		t.Errorf("%+v", p)
	}
	if len(p.attrs) != 3 || p.attrs["event"] != "order" || p.attrs["order"] != int64(9007199254740993) {
		t.Errorf("attributes %v", p.attrs)
	}
	if err := plog.NewLogRecord().Attributes().FromRaw(p.attrs); err != nil {
		t.Error(err)
	}
	const odd = `{"level":"error","trace_id":"nonsense","count":2}`
	if p := parse(odd); p.body != odd || p.severity != plog.SeverityNumberError || !p.trace.IsEmpty() {
		t.Errorf("without a message: %+v", p)
	}
	if p := parse(`{"a":1} {"b":2}`); p.body != `{"a":1} {"b":2}` || p.attrs != nil {
		t.Errorf("two objects: %+v", p)
	}
}

func TestTraceInText(t *testing.T) {
	for _, line := range []string{"WARN slow trace_id=" + aTrace + " span_id=" + aSpan, `traceparent: 00-` + aTrace + `-` + aSpan + `-01`} {
		if p := parse(line); p.trace.String() != aTrace || p.span.String() != aSpan || p.body != line {
			t.Errorf("%s: %+v", line, p)
		}
	}
	if p := parse("trace_id=" + strings.Repeat("0", 32)); !p.trace.IsEmpty() {
		t.Error("a trace of zeros")
	}
}

func TestLinesThatBelongTogether(t *testing.T) {
	now := time.Now()
	for name, want := range map[string][]string{
		"plain":  {"one", "two"},
		"java":   {"ERROR no", "java.lang.X: boom\n\tat a.B(B.java:1)\nCaused by: java.io.Y\n\tat c.D(D.java:2)\n\t... 3 more", "INFO next"},
		"python": {"ERROR failed\nTraceback (most recent call last):\n  File \"a.py\", line 1\nValueError: x", "INFO next"},
		"go":     {"panic: boom\n\ngoroutine 1 [running]:\nmain.main()\n\t/app/main.go:10 +0x1d"},
		"object": {"{\n  \"a\": 1\n}", "next"},
	} {
		var j joiner
		var got []string
		for _, l := range strings.Split(strings.Join(want, "\n"), "\n") {
			if e, ok := j.add(entry{at: now, text: "\x1b[32m" + l + "\x1b[0m\r"}, now); ok {
				got = append(got, e.text)
			}
		}
		if e, ok := j.flush(); ok {
			got = append(got, e.text)
		}
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("%s:\n%q\nwant\n%q", name, got, want)
		}
	}
	var j joiner
	n := 0
	for range 3 * maxEntryLines {
		if e, ok := j.add(entry{text: " " + strings.Repeat("x", 200)}, now); ok {
			if n++; len(e.text) > maxEntryBytes {
				t.Errorf("an entry of %d bytes", len(e.text))
			}
		}
	}
	if n != 2 {
		t.Errorf("%d entries ended, want 2", n)
	}
}

func TestLimiterCountsTheMinuteOfTheEntry(t *testing.T) {
	l := limiter{max: 2}
	start := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
	sent := 0
	for i := range 10 { // written over five minutes, read at once
		if fits, _ := l.take(start.Add(time.Duration(i) * 30 * time.Second)); fits {
			sent++
		}
	}
	if sent != 10 {
		t.Errorf("%d of 10 while catching up", sent)
	}
	at := start.Add(time.Hour)
	for range 5 {
		l.take(at)
	}
	if n := l.over(at.Add(time.Second)); n != 0 {
		t.Error("the minute is not over")
	}
	if fits, n := l.take(at.Add(time.Minute)); !fits || n != 3 {
		t.Errorf("fits %v, %d left out, want 3", fits, n)
	}
}
