package main

import (
	"strings"
	"time"
)

const (
	maxEntryBytes = 32 << 10 // what Tracova keeps of one
	maxEntryLines = 500
)

// entry is one thing a container said: a line, or several that belong
// together, such as an error with its stack trace.
type entry struct {
	at     time.Time
	stderr bool
	text   string
}

// joiner puts the lines of one stream together.
type joiner struct {
	open    bool
	first   entry
	text    strings.Builder
	lines   int
	block   blockKind
	touched time.Time // when the last line came, by our clock
}

type blockKind int

const (
	noBlock  blockKind = iota
	python             // ends with the first line that is not indented: the error itself
	goPanic            // goes on until there is a pause
	oneBlock           // only what is plainly a continuation
)

// add takes a line and returns the entry that it ends, if any.
func (j *joiner) add(l entry, now time.Time) (done entry, ok bool) {
	l.text = strings.TrimRight(colours.ReplaceAllString(l.text, ""), " \t\r")
	if j.open && j.lines < maxEntryLines && j.belongs(l.text) {
		if j.text.Len()+len(l.text) < maxEntryBytes {
			j.text.WriteByte('\n')
			j.text.WriteString(l.text)
		}
		j.lines++
		j.touched = now
		return entry{}, false
	}
	done, ok = j.flush()
	if strings.TrimSpace(l.text) == "" {
		return done, ok
	}
	j.open, j.first, j.lines, j.touched, j.block = true, l, 1, now, opens(l.text)
	j.text.WriteString(l.text)
	return done, ok
}

func opens(text string) blockKind {
	switch {
	case strings.HasPrefix(text, "Traceback (most recent call last)"):
		return python
	case strings.HasPrefix(text, "Exception in thread "):
		return oneBlock
	case strings.HasPrefix(text, "panic: "), strings.HasPrefix(text, "fatal error: "), crash.MatchString(text):
		return goPanic
	}
	return oneBlock
}

func (j *joiner) belongs(text string) bool {
	if j.block == goPanic {
		return true
	}
	if text == "" {
		return false
	}
	if text[0] == ' ' || text[0] == '\t' {
		return true
	}
	if j.block == python {
		j.block = oneBlock
		return true
	}
	switch text {
	case "}", "]", ")", "},", "],", "};", ");", "})", "});":
		return true
	}
	if strings.HasPrefix(text, "Traceback (most recent call last)") {
		j.block = python
		return true
	}
	return strings.HasPrefix(text, "Caused by: ")
}

func (j *joiner) flush() (entry, bool) {
	if !j.open {
		return entry{}, false
	}
	done := j.first
	done.text = j.text.String()
	j.open = false
	j.text.Reset()
	return done, true
}
