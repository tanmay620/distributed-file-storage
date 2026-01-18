package main

import (
	"bytes"
	"testing"
)

func TestNewEncryptionKey(t *testing.T) {
	key := newEncryptionKey()
	for i := 0; i < len(key); i++ {
		if key[i] == 0x0 {
			t.Errorf("0 bytes")
		}
	}
}
func TestCopyEncryptDecrypt(t *testing.T) {
	paylaod := "foo not bar"
	src := bytes.NewReader([]byte(paylaod))
	dst := new(bytes.Buffer)
	key := newEncryptionKey()
	_, err := copyEncrypt(key, src, dst)
	if err != nil {
		t.Error(err)
	}

	out := new(bytes.Buffer)
	nw, err := copyDecrypt(key, dst, out)
	if err != nil {
		t.Error(err)
	}

	if nw != 16+len(paylaod) {
		t.Fail()
	}

	if out.String() != paylaod {
		t.Errorf("decryption failed!!!")
	}
}
