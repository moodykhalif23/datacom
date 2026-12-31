package pipeline

import (
	"bytes"
	"unicode/utf8"
)

const (
	xmlDone = iota // no complete markup is left; next stops short of len(b) when some was cut off
	xmlOpen
	xmlClose
	xmlEmpty
	xmlCDATA // its content comes back as name
	xmlOther
)

// xmlNext yields what encoding/xml would from well-formed input, text still escaped, and validates nothing.
func xmlNext(b []byte, i int) (text []byte, kind int, name, attrs []byte, next int) {
	lt := bytes.IndexByte(b[i:], '<')
	if lt < 0 {
		return b[i:], xmlDone, nil, nil, len(b)
	}
	text, i = b[i:i+lt], i+lt
	if i+1 == len(b) {
		return text, xmlDone, nil, nil, i
	}
	end := -1
	switch b[i+1] {
	case '!', '?':
		var cdata bool
		if end, name, cdata = xmlSkip(b, i); cdata {
			kind = xmlCDATA
		} else {
			kind = xmlOther
		}
	case '/':
		if gt := bytes.IndexByte(b[i:], '>'); gt >= 0 {
			name, _, _ = tagName(b[:i+gt+1], i+2)
			kind, end = xmlClose, i+gt+1
		}
	default:
		var at int
		var ok bool
		if name, at, ok = tagName(b, i+1); ok {
			if gt := tagEnd(b, at); gt >= 0 {
				kind, attrs, end = xmlOpen, b[at:gt], gt+1
				if b[gt-1] == '/' {
					kind, attrs = xmlEmpty, b[at:gt-1]
				}
			}
		}
	}
	if end < 0 {
		return text, xmlDone, nil, nil, i
	}
	return text, kind, name, attrs, end
}

func tagName(b []byte, i int) (local []byte, end int, ok bool) {
	for start, colon := i, -1; i < len(b); i++ {
		switch b[i] {
		case ' ', '\t', '\r', '\n', '/', '>':
			if colon > start && colon < i-1 {
				start = colon + 1
			}
			return b[start:i], i, true
		case ':':
			if colon < 0 {
				colon = i
			}
		}
	}
	return nil, i, false
}

// encoding/xml takes a prefix off only when something stands on both sides of the colon
func xmlLocal(name []byte) []byte {
	if c := bytes.IndexByte(name, ':'); c > 0 && c < len(name)-1 {
		return name[c+1:]
	}
	return name
}

func tagEnd(b []byte, i int) int {
	for ; i < len(b); i++ {
		switch b[i] {
		case '>':
			return i
		case '"', '\'': // a quoted value may hold a >
			q := bytes.IndexByte(b[i+1:], b[i])
			if q < 0 {
				return -1
			}
			i += q + 1
		}
	}
	return -1
}

func xmlSkip(b []byte, i int) (end int, content []byte, cdata bool) {
	find := func(skip int, closer string) int {
		if skip > len(b)-i {
			return -1
		}
		if k := bytes.Index(b[i+skip:], []byte(closer)); k >= 0 {
			return i + skip + k + len(closer)
		}
		return -1
	}
	switch rest := b[i:]; {
	case rest[1] == '?':
		return find(2, "?>"), nil, false
	case bytes.HasPrefix(rest, []byte("<!--")):
		return find(4, "-->"), nil, false
	case bytes.HasPrefix(rest, []byte("<![CDATA[")):
		if end = find(9, "]]>"); end < 0 {
			return -1, nil, false
		}
		return end, b[i+9 : end-3], true
	}
	// a directive such as DOCTYPE nests <...> and quotes; encoding/xml takes the byte after <! as it comes
	for depth, j := 0, i+3; j < len(b); j++ {
		switch b[j] {
		case '>':
			if depth == 0 {
				return j + 1, nil, false
			}
			depth--
		case '<':
			if !bytes.HasPrefix(b[j:], []byte("<!--")) {
				depth++
			} else if k := bytes.Index(b[j+4:], []byte("-->")); k >= 0 {
				j += k + 6
			} else {
				return -1, nil, false
			}
		case '"', '\'':
			q := bytes.IndexByte(b[j+1:], b[j])
			if q < 0 {
				return -1, nil, false
			}
			j += q + 1
		}
	}
	return -1, nil, false
}

func xmlAttrs(a []byte, f func(k, v []byte)) {
	for {
		eq := bytes.IndexByte(a, '=')
		if eq < 0 {
			return
		}
		k := xmlLocal(bytes.TrimSpace(a[:eq]))
		a = bytes.TrimLeft(a[eq+1:], " \t\r\n")
		if len(a) < 2 || a[0] != '"' && a[0] != '\'' {
			return
		}
		q := bytes.IndexByte(a[1:], a[0])
		if q < 0 {
			return
		}
		v := a[1 : 1+q]
		if bytes.IndexByte(v, '&') >= 0 || bytes.IndexByte(v, '\r') >= 0 {
			v = appendXMLText(nil, v, false)
		}
		f(k, v)
		a = a[q+2:]
	}
}

// encoding/xml turns \r\n and \r into \n in all text, CDATA included
func appendXMLText(dst, s []byte, raw bool) []byte {
	if bytes.IndexByte(s, '\r') < 0 && (raw || bytes.IndexByte(s, '&') < 0) {
		return append(dst, s...)
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\r':
			dst = append(dst, '\n')
			if i+1 < len(s) && s[i+1] == '\n' {
				i++
			}
		case c == '&' && !raw:
			if r, n := xmlEntity(s[i:]); n > 0 {
				dst, i = utf8.AppendRune(dst, r), i+n-1
			} else {
				dst = append(dst, c)
			}
		default:
			dst = append(dst, c)
		}
	}
	return dst
}

func xmlEntity(s []byte) (rune, int) {
	semi := bytes.IndexByte(s[:min(len(s), 12)], ';')
	if semi < 2 {
		return 0, 0
	}
	switch name := s[1:semi]; string(name) {
	case "lt":
		return '<', semi + 1
	case "gt":
		return '>', semi + 1
	case "amp":
		return '&', semi + 1
	case "apos":
		return '\'', semi + 1
	case "quot":
		return '"', semi + 1
	default:
		if name[0] != '#' {
			return 0, 0
		}
		digits, base := name[1:], rune(10)
		if len(digits) > 0 && digits[0] == 'x' {
			digits, base = digits[1:], 16
		}
		var r rune
		for _, c := range digits {
			d := rune(16)
			switch {
			case c >= '0' && c <= '9':
				d = rune(c - '0')
			case c >= 'a' && c <= 'f':
				d = rune(c-'a') + 10
			case c >= 'A' && c <= 'F':
				d = rune(c-'A') + 10
			}
			if d >= base {
				return 0, 0
			}
			if r = r*base + d; r > utf8.MaxRune {
				return 0, 0
			}
		}
		if len(digits) == 0 || r != '\t' && r != '\n' && r != '\r' && r < 0x20 || r == 0xFFFE || r == 0xFFFF {
			return 0, 0
		}
		return r, semi + 1
	}
}

// follows looks for the rarer byte, which bytes.Index would not on text full of <
func follows(b []byte, first, then byte) bool {
	for i := 0; ; i++ {
		k := bytes.IndexByte(b[i:], then)
		if k < 0 {
			return false
		}
		if i += k; i > 0 && b[i-1] == first {
			return true
		}
	}
}

// lastEnd is the offset just past the last </name> in b, under any prefix, or 0.
func lastEnd(b []byte, name string) int {
	tail := []byte(name + ">")
	for {
		k := bytes.LastIndex(b, tail)
		lt := bytes.LastIndexByte(b[:max(k, 0)], '<')
		if lt < 0 {
			return 0
		}
		if b[lt+1] == '/' {
			end := lt + bytes.IndexByte(b[lt:], '>') + 1
			if local, _, _ := tagName(b[:end], lt+2); string(local) == name {
				return end
			}
		}
		b = b[:lt] // an opening tag or a longer name: the row end before it may still be whole
	}
}

type xmlSplit struct {
	splitPos
	name string
}

func (s *xmlSplit) scan(b []byte, eof bool) {
	i := s.end
	// where no comment, CDATA section or instruction opens, every </name> is a real end tag
	if rest := b[i:]; !follows(rest, '<', '!') && !follows(rest, '<', '?') {
		if end := lastEnd(rest, s.name); end > 0 {
			i += end
			s.last = i
		}
	}
	for {
		lt := bytes.IndexByte(b[i:], '<')
		if lt < 0 {
			i = len(b)
			break
		}
		if i += lt; i+1 == len(b) {
			break
		}
		end := -1
		switch b[i+1] {
		case '!', '?':
			end, _, _ = xmlSkip(b, i)
		case '/':
			if gt := bytes.IndexByte(b[i:], '>'); gt >= 0 {
				end = i + gt + 1
				if name, _, _ := tagName(b[:end], i+2); string(name) == s.name {
					s.last = end
				}
			}
		default:
			if name, at, ok := tagName(b, i+1); ok && string(name) != s.name {
				end = at
			} else if ok {
				if gt := tagEnd(b, at); gt >= 0 {
					if end = gt + 1; b[gt-1] == '/' {
						s.last = end
					}
				}
			}
		}
		if end < 0 {
			break
		}
		i = end
	}
	s.end = i
}
