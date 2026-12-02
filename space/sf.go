package space

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// RFC 9651 Structured Field types used by RFC 9421 HTTP Message Signatures and
// ATProto Space Commit/Record MAC headers.

type sfValueKind uint8

const (
	sfInteger sfValueKind = iota + 1
	sfString
	sfToken
	sfByteSeq
	sfBoolean
)

type sfBareItem struct {
	kind  sfValueKind
	i64   int64
	str   string
	bytes []byte
	boolv bool
}

type sfParam struct {
	key string
	val sfBareItem
}

type sfItem struct {
	val    sfBareItem
	params []sfParam
}

type sfInnerList struct {
	items  []sfItem
	params []sfParam
}

type sfMember struct {
	key       string
	isList    bool
	item      sfItem
	innerList sfInnerList
}

type sfDict []sfMember

func (d sfDict) get(key string) (sfMember, bool) {
	for _, m := range d {
		if m.key == key {
			return m, true
		}
	}
	return sfMember{}, false
}

func getParam(params []sfParam, key string) (sfBareItem, bool) {
	for _, p := range params {
		if p.key == key {
			return p.val, true
		}
	}
	return sfBareItem{}, false
}

func serializeSFBareItem(b *strings.Builder, v sfBareItem) {
	switch v.kind {
	case sfInteger:
		b.WriteString(strconv.FormatInt(v.i64, 10))
	case sfString:
		b.WriteByte('"')
		for i := range len(v.str) {
			c := v.str[i]
			if c == '"' || c == '\\' {
				b.WriteByte('\\')
			}
			b.WriteByte(c)
		}
		b.WriteByte('"')
	case sfToken:
		b.WriteString(v.str)
	case sfByteSeq:
		b.WriteByte(':')
		b.WriteString(base64.StdEncoding.EncodeToString(v.bytes))
		b.WriteByte(':')
	case sfBoolean:
		if v.boolv {
			b.WriteString("?1")
		} else {
			b.WriteString("?0")
		}
	}
}

func serializeSFParams(b *strings.Builder, params []sfParam) {
	for _, p := range params {
		b.WriteByte(';')
		b.WriteString(p.key)
		if p.val.kind == sfBoolean && p.val.boolv {
			continue
		}
		b.WriteByte('=')
		serializeSFBareItem(b, p.val)
	}
}

func serializeSFItem(it sfItem) string {
	var b strings.Builder
	serializeSFBareItem(&b, it.val)
	serializeSFParams(&b, it.params)
	return b.String()
}

func serializeSFInnerList(il sfInnerList) string {
	var b strings.Builder
	b.WriteByte('(')
	for i, it := range il.items {
		if i > 0 {
			b.WriteByte(' ')
		}
		serializeSFBareItem(&b, it.val)
		serializeSFParams(&b, it.params)
	}
	b.WriteByte(')')
	serializeSFParams(&b, il.params)
	return b.String()
}

func serializeSFDict(d sfDict) string {
	var b strings.Builder
	for i, m := range d {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(m.key)
		if m.isList {
			b.WriteByte('=')
			b.WriteString(serializeSFInnerList(m.innerList))
		} else if m.item.val.kind == sfBoolean && m.item.val.boolv {
			serializeSFParams(&b, m.item.params)
		} else {
			b.WriteByte('=')
			serializeSFBareItem(&b, m.item.val)
			serializeSFParams(&b, m.item.params)
		}
	}
	return b.String()
}

// sfParser is a strict RFC 9651 parser for Dictionary, InnerList, and BareItem.
type sfParser struct {
	s   string
	pos int
}

func parseSFDictionary(input string) (sfDict, error) {
	p := &sfParser{s: input}
	p.skipSP()
	if p.eof() {
		return nil, nil
	}
	var out sfDict
	indexByKey := make(map[string]int)
	for {
		key, err := p.parseKey()
		if err != nil {
			return nil, err
		}
		var m sfMember
		m.key = key
		if !p.eof() && p.peek() == '=' {
			p.pos++
			if !p.eof() && p.peek() == '(' {
				il, err := p.parseInnerList()
				if err != nil {
					return nil, err
				}
				m.isList = true
				m.innerList = il
			} else {
				it, err := p.parseItem()
				if err != nil {
					return nil, err
				}
				m.item = it
			}
		} else {
			params, err := p.parseParams()
			if err != nil {
				return nil, err
			}
			m.item = sfItem{val: sfBareItem{kind: sfBoolean, boolv: true}, params: params}
		}
		if idx, dup := indexByKey[key]; dup {
			out[idx] = m
		} else {
			indexByKey[key] = len(out)
			out = append(out, m)
		}
		p.skipOWS()
		if p.eof() {
			return out, nil
		}
		if p.peek() != ',' {
			return nil, fmt.Errorf("sf: expected ',' at offset %d", p.pos)
		}
		p.pos++
		p.skipOWS()
		if p.eof() {
			return nil, errors.New("sf: trailing comma in dictionary")
		}
	}
}

func (p *sfParser) eof() bool  { return p.pos >= len(p.s) }
func (p *sfParser) peek() byte { return p.s[p.pos] }

func (p *sfParser) skipSP() {
	for !p.eof() && p.s[p.pos] == ' ' {
		p.pos++
	}
}

func (p *sfParser) skipOWS() {
	for !p.eof() && (p.s[p.pos] == ' ' || p.s[p.pos] == '\t') {
		p.pos++
	}
}

func (p *sfParser) parseKey() (string, error) {
	if p.eof() {
		return "", errors.New("sf: unexpected end expecting key")
	}
	c := p.s[p.pos]
	if (c < 'a' || c > 'z') && c != '*' {
		return "", fmt.Errorf("sf: invalid key start %q at offset %d", c, p.pos)
	}
	start := p.pos
	p.pos++
	for !p.eof() {
		c = p.s[p.pos]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' || c == '*' {
			p.pos++
		} else {
			break
		}
	}
	return p.s[start:p.pos], nil
}

func (p *sfParser) parseInnerList() (sfInnerList, error) {
	if p.eof() || p.peek() != '(' {
		return sfInnerList{}, errors.New("sf: expected '('")
	}
	p.pos++
	var items []sfItem
	for {
		p.skipSP()
		if p.eof() {
			return sfInnerList{}, errors.New("sf: unterminated inner list")
		}
		if p.peek() == ')' {
			p.pos++
			params, err := p.parseParams()
			if err != nil {
				return sfInnerList{}, err
			}
			return sfInnerList{items: items, params: params}, nil
		}
		it, err := p.parseItem()
		if err != nil {
			return sfInnerList{}, err
		}
		items = append(items, it)
		if p.eof() {
			return sfInnerList{}, errors.New("sf: unterminated inner list")
		}
		if p.peek() != ' ' && p.peek() != ')' {
			return sfInnerList{}, fmt.Errorf("sf: expected SP or ')' in inner list at offset %d", p.pos)
		}
	}
}

func (p *sfParser) parseItem() (sfItem, error) {
	val, err := p.parseBareItem()
	if err != nil {
		return sfItem{}, err
	}
	params, err := p.parseParams()
	if err != nil {
		return sfItem{}, err
	}
	return sfItem{val: val, params: params}, nil
}

func (p *sfParser) parseParams() ([]sfParam, error) {
	var params []sfParam
	var idxByKey map[string]int
	for !p.eof() && p.peek() == ';' {
		p.pos++
		p.skipSP()
		k, err := p.parseKey()
		if err != nil {
			return nil, err
		}
		v := sfBareItem{kind: sfBoolean, boolv: true}
		if !p.eof() && p.peek() == '=' {
			p.pos++
			v, err = p.parseBareItem()
			if err != nil {
				return nil, err
			}
		}
		if idxByKey == nil {
			idxByKey = make(map[string]int, 4)
		}
		if idx, dup := idxByKey[k]; dup {
			params[idx].val = v
		} else {
			idxByKey[k] = len(params)
			params = append(params, sfParam{key: k, val: v})
		}
	}
	return params, nil
}

func (p *sfParser) parseBareItem() (sfBareItem, error) {
	if p.eof() {
		return sfBareItem{}, errors.New("sf: unexpected end expecting bare item")
	}
	c := p.peek()
	switch {
	case c == '"':
		s, err := p.parseString()
		return sfBareItem{kind: sfString, str: s}, err
	case c == ':':
		b, err := p.parseByteSeq()
		return sfBareItem{kind: sfByteSeq, bytes: b}, err
	case c == '?':
		b, err := p.parseBool()
		return sfBareItem{kind: sfBoolean, boolv: b}, err
	case c == '-' || (c >= '0' && c <= '9'):
		n, err := p.parseInt()
		return sfBareItem{kind: sfInteger, i64: n}, err
	case (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '*':
		tok, err := p.parseToken()
		return sfBareItem{kind: sfToken, str: tok}, err
	default:
		return sfBareItem{}, fmt.Errorf("sf: unexpected byte %q at offset %d", c, p.pos)
	}
}

func (p *sfParser) parseString() (string, error) {
	p.pos++ // skip '"'
	var b strings.Builder
	for !p.eof() {
		c := p.s[p.pos]
		p.pos++
		if c == '\\' {
			if p.eof() {
				return "", errors.New("sf: unterminated escape in string")
			}
			esc := p.s[p.pos]
			if esc != '"' && esc != '\\' {
				return "", fmt.Errorf("sf: invalid escape \\%c", esc)
			}
			p.pos++
			b.WriteByte(esc)
			continue
		}
		if c == '"' {
			return b.String(), nil
		}
		if c < 0x20 || c > 0x7e {
			return "", fmt.Errorf("sf: invalid char 0x%02x in string", c)
		}
		b.WriteByte(c)
	}
	return "", errors.New("sf: unterminated string")
}

func (p *sfParser) parseByteSeq() ([]byte, error) {
	p.pos++ // skip ':'
	start := p.pos
	for !p.eof() {
		c := p.s[p.pos]
		if c == ':' {
			b64 := p.s[start:p.pos]
			p.pos++
			enc := base64.StdEncoding
			if !strings.ContainsRune(b64, '=') {
				enc = base64.RawStdEncoding
			}
			decoded, err := enc.DecodeString(b64)
			if err != nil {
				return nil, fmt.Errorf("sf: invalid base64 byte sequence: %w", err)
			}
			return decoded, nil
		}
		if !isBase64Char(c) {
			return nil, fmt.Errorf("sf: invalid char %q in byte sequence", c)
		}
		p.pos++
	}
	return nil, errors.New("sf: unterminated byte sequence")
}

func (p *sfParser) parseBool() (bool, error) {
	p.pos++ // skip '?'
	if p.eof() {
		return false, errors.New("sf: unterminated boolean")
	}
	c := p.s[p.pos]
	p.pos++
	switch c {
	case '1':
		return true, nil
	case '0':
		return false, nil
	default:
		return false, fmt.Errorf("sf: invalid boolean ?%c", c)
	}
}

func (p *sfParser) parseInt() (int64, error) {
	start := p.pos
	if p.s[p.pos] == '-' {
		p.pos++
	}
	digitStart := p.pos
	for !p.eof() && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
		p.pos++
	}
	if p.pos == digitStart {
		return 0, errors.New("sf: invalid integer")
	}
	if !p.eof() && p.s[p.pos] == '.' {
		return 0, errors.New("sf: decimals not supported")
	}
	if p.pos-digitStart > 15 {
		return 0, errors.New("sf: integer exceeds 15 digits")
	}
	return strconv.ParseInt(p.s[start:p.pos], 10, 64)
}

func (p *sfParser) parseToken() (string, error) {
	start := p.pos
	p.pos++
	for !p.eof() {
		c := p.s[p.pos]
		if isTChar(c) || c == ':' || c == '/' {
			p.pos++
		} else {
			break
		}
	}
	return p.s[start:p.pos], nil
}

func isBase64Char(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/' || c == '='
}

func isTChar(c byte) bool {
	if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
		return true
	}
	switch c {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return false
}
