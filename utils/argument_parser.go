package utils

import (
	"errors"
)

type fmsState int

const (
	stateArgumentOutside fmsState = iota
	stateArgumentStart
	stateArgumentEnd
)

var errEndOfLine = errors.New("end of line")

type cmdArgumentParser struct {
	s            string
	i            int
	length       int
	state        fmsState
	startToken   byte
	shouldEscape bool
	currArgument []byte
	err          error
}

func newCmdArgumentParser(s string) *cmdArgumentParser {
	return &cmdArgumentParser{
		s:            s,
		i:            -1,
		length:       len(s),
		currArgument: make([]byte, 0, 16),
	}
}

func (p *cmdArgumentParser) parse() (arguments []string) {
	for {
		p.next()

		if p.err != nil {
			if p.shouldEscape {
				p.currArgument = append(p.currArgument, '\\')
			}

			if len(p.currArgument) > 0 {
				arguments = append(arguments, string(p.currArgument))
			}

			return
		}

		switch p.state {
		case stateArgumentOutside:
			p.detectStartToken()
		case stateArgumentStart:
			if !p.detectEnd() {
				p.detectContent()
			}
		case stateArgumentEnd:
			p.state = stateArgumentOutside
			arguments = append(arguments, string(p.currArgument))
			p.currArgument = p.currArgument[:0]
		}
	}
}

func (p *cmdArgumentParser) previous() {
	if p.i >= 0 {
		p.i--
	}
}

func (p *cmdArgumentParser) next() {
	if p.length-p.i == 1 {
		p.err = errEndOfLine
		return
	}
	p.i++
}

func isArgSpace(c byte) bool {
	return c == ' ' || c == '\t'
}

func (p *cmdArgumentParser) detectStartToken() {
	c := p.s[p.i]
	if isArgSpace(c) {
		return
	}

	switch c {
	case '\\':
		p.startToken = 0
		p.shouldEscape = true
	case '"', '\'':
		p.startToken = c
	default:
		p.startToken = 0
		p.previous()
	}
	p.state = stateArgumentStart
}

func (p *cmdArgumentParser) detectContent() {
	c := p.s[p.i]

	if p.shouldEscape {
		switch c {
		case ' ', '\\', p.startToken:
			p.currArgument = append(p.currArgument, c)
		default:
			p.currArgument = append(p.currArgument, '\\', c)
		}
		p.shouldEscape = false
		return
	}

	if c == '\\' {
		p.shouldEscape = true
	} else {
		p.currArgument = append(p.currArgument, c)
	}
}

func (p *cmdArgumentParser) detectEnd() (detected bool) {
	c := p.s[p.i]

	if p.startToken == 0 {
		if isArgSpace(c) && !p.shouldEscape {
			p.state = stateArgumentEnd
			p.previous()
			return true
		}
		return false
	}

	if c == p.startToken && !p.shouldEscape {
		p.state = stateArgumentEnd
		return true
	}

	return false
}

func ParseCmdArguments(s string) (arguments []string) {
	return newCmdArgumentParser(s).parse()
}
