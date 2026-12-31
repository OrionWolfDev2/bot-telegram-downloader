package ui

import (
	"strings"
	"testing"
	"time"
)

func TestHumanBytes(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{0, "0.0 B"},
		{512, "512.0 B"},
		{2048, "2.0 KB"},
		{1.5 * 1024 * 1024, "1.5 MB"},
		{3 * 1024 * 1024 * 1024, "3.0 GB"},
	}
	for _, c := range cases {
		if got := HumanBytes(c.in); got != c.want {
			t.Errorf("HumanBytes(%v)=%q, esperaba %q", c.in, got, c.want)
		}
	}
}

func TestHumanDur(t *testing.T) {
	if HumanDur(59*time.Second) != "00:59" {
		t.Error("59s")
	}
	if HumanDur(61*time.Second) != "01:01" {
		t.Error("61s")
	}
	if HumanDur(3665*time.Second) != "1:01:05" {
		t.Error("3665s")
	}
}

func TestBar(t *testing.T) {
	if Bar(0, 4) != "░░░░" {
		t.Error("barra vacía")
	}
	if Bar(1, 4) != "━━━━" {
		t.Error("barra llena")
	}
	b := Bar(0.5, 4)
	if len([]rune(b)) != 4 {
		t.Errorf("longitud=%d", len([]rune(b)))
	}
	if Bar(-1, 4) != "░░░░" || Bar(2, 4) != "━━━━" {
		t.Error("clamps")
	}
}

func TestProgressRender(t *testing.T) {
	s := State{
		FileName: "video.mkv",
		Size:     1024 * 1024 * 1024,
		DLBytes:  600 * 1024 * 1024,
		ULBytes:  400 * 1024 * 1024,
		DLRate:   50 * 1024 * 1024,
		ULRate:   40 * 1024 * 1024,
		Elapsed:  30 * time.Second,
	}
	out := Progress(s)
	for _, want := range []string{"TURBO TRANSFER", "video.mkv", "⬇", "⬆", "━", "░", "queda"} {
		if !strings.Contains(out, want) {
			t.Errorf("Progress sin %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "<b>") || strings.Contains(out, "<code>") {
		t.Error("el render no debe llevar HTML (MTProto no lo parsea)")
	}
}

func TestDoneRender(t *testing.T) {
	s := State{
		FileName: "video.mkv",
		Size:     1024,
		DLBytes:  1024,
		ULBytes:  1024,
		Elapsed:  2 * time.Second,
	}
	out := Done(s)
	if !strings.Contains(out, "COMPLETADA") {
		t.Errorf("Done sin marca de éxito:\n%s", out)
	}
}
