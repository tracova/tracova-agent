package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"time"
)

// readLog reads Docker's answer to "logs" and calls each for every line.
// Without a terminal, each message has a header that names its stream and
// length; with one, there is only text. Docker cuts lines at 16 KB; the parts
// are put together again.
func readLog(r io.Reader, tty bool, each func(entry) error) error {
	br := bufio.NewReaderSize(r, 32<<10)
	if tty {
		for {
			text, err := readLine(br)
			if text != "" {
				if err := each(stamped(text, false)); err != nil {
					return err
				}
			}
			if err != nil {
				return ended(err)
			}
		}
	}
	var parts [2]*entry // by stream
	for {
		var head [8]byte
		if _, err := io.ReadFull(br, head[:]); err != nil {
			return ended(err)
		}
		if head[0] > 3 || head[1]|head[2]|head[3] != 0 {
			return errors.New("not Docker's log format")
		}
		size := int64(binary.BigEndian.Uint32(head[4:]))
		var b strings.Builder
		if _, err := io.CopyN(&b, br, min(size, maxEntryBytes)); err != nil {
			return unexpected(err)
		}
		rest, last := size-int64(b.Len()), byte(0)
		if rest > 0 { // more than Tracova keeps; only its end says something
			if _, err := io.CopyN(io.Discard, br, rest-1); err != nil {
				return unexpected(err)
			}
			var err error
			if last, err = br.ReadByte(); err != nil {
				return unexpected(err)
			}
		} else if b.Len() > 0 {
			last = b.String()[b.Len()-1]
		}
		stream := 0
		if head[0] >= 2 {
			stream = 1
		}
		e := stamped(strings.TrimRight(b.String(), "\r\n"), stream == 1)
		if p := parts[stream]; p != nil {
			if room := maxEntryBytes - len(p.text); room > 0 {
				p.text += e.text[:min(room, len(e.text))]
			}
			p.at = e.at
		} else {
			parts[stream] = &e
		}
		if last == '\n' {
			done := *parts[stream]
			parts[stream] = nil
			if err := each(done); err != nil {
				return err
			}
		}
	}
}

// ended makes the end of the log no error.
func ended(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// readLine is one line of any length, of which it keeps maxEntryBytes.
func readLine(br *bufio.Reader) (string, error) {
	var b strings.Builder
	for {
		part, err := br.ReadSlice('\n')
		if room := maxEntryBytes - b.Len(); room > 0 {
			b.Write(part[:min(room, len(part))])
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return strings.TrimRight(b.String(), "\r\n"), err
		}
	}
}

// stamped takes off the time that Docker puts before a line.
func stamped(text string, stderr bool) entry {
	if t, rest, ok := strings.Cut(text, " "); ok || t != "" {
		if at, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return entry{at: at, stderr: stderr, text: rest}
		}
	}
	return entry{at: time.Now(), stderr: stderr, text: text}
}
