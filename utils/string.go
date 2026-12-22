package utils

import (
	"crypto/rand"
	"math/big"
)

// ASCII values 33 ~ 126
const _dcl = 126 - 33 + 1

var defaultCharacters [_dcl]byte

func init() {
	for i := range _dcl {
		defaultCharacters[i] = byte(i + 33)
	}
}

func RandString(length int, characters ...byte) string {
	if len(characters) == 0 {
		characters = defaultCharacters[:]
	}

	n := big.NewInt(int64(len(characters)))
	rs := make([]byte, length)

	for i := range length {
		idx, err := rand.Int(rand.Reader, n)
		if err != nil {
			panic("crypto/rand failed: " + err.Error())
		}
		rs[i] = characters[idx.Int64()]
	}

	return string(rs)
}
