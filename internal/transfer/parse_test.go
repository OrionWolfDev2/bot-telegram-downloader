package transfer

import "testing"

func TestParseLink(t *testing.T) {
	cases := []struct {
		in    string
		chat  string
		msgID int
		isID  bool
	}{
		{"https://t.me/c/123456/789", "123456", 789, true},
		{"http://t.me/c/123456/789", "123456", 789, true},
		{"https://t.me/micanal/456", "micanal", 456, false},
		{"mira https://t.me/c/111/222 por favor", "111", 222, true},
		{"https://t.me/telegram/10", "telegram", 10, false},
	}
	for _, c := range cases {
		l := ParseLink(c.in)
		if l == nil {
			t.Fatalf("ParseLink(%q)=nil", c.in)
		}
		if l.Chat != c.chat || l.MsgID != c.msgID || l.IsID != c.isID {
			t.Errorf("ParseLink(%q)=%+v, esperaba %s/%d/%v",
				c.in, l, c.chat, c.msgID, c.isID)
		}
	}
}

func TestParseLinkInvalid(t *testing.T) {
	for _, s := range []string{
		"https://t.me/joinchat/abc",
		"https://t.me/micanal",
		"hola mundo",
		"https://telegram.me/x/1",
		"",
	} {
		if l := ParseLink(s); l != nil {
			t.Errorf("ParseLink(%q) debía ser nil, obtuve %+v", s, l)
		}
	}
}

func TestTruncate(t *testing.T) {
	if truncate("hola") != "hola" {
		t.Error("texto corto no debe cambiar")
	}
	long := make([]rune, 2000)
	for i := range long {
		long[i] = 'x'
	}
	got := truncate(string(long))
	if len([]rune(got)) != 1024 {
		t.Errorf("longitud=%d, esperaba 1024", len([]rune(got)))
	}
}
