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
	if len([]rune(Bar(0.5, 10))) != 10 {
		t.Error("longitud")
	}
	if Bar(-1, 4) != "░░░░" || Bar(2, 4) != "━━━━" {
		t.Error("clamps")
	}
}

func TestWelcome(t *testing.T) {
	w := Welcome()
	if !strings.Contains(w, "https://t.me/c/") {
		t.Error("Welcome sin ejemplo de enlace")
	}
}

func TestProgressMinimal(t *testing.T) {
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
	lines := strings.Split(out, "\n")
	if len(lines) < 3 || len(lines) > 4 {
		t.Errorf("Progress debe tener 3-4 líneas, tiene %d:\n%s", len(lines), out)
	}
	if !strings.Contains(lines[0], "video.mkv") {
		t.Errorf("primera línea sin nombre: %q", lines[0])
	}
	for _, want := range []string{"⬇", "⬆", "━", "░", "⏳"} {
		if !strings.Contains(out, want) {
			t.Errorf("Progress sin %q:\n%s", want, out)
		}
	}
	// sin adornos: sin cajas, sin HTML, sin emoji decorativos de cabecera
	for _, banned := range []string{"╭", "╮", "<b>", "<code>", "TURBO", "COMPLETADA"} {
		if strings.Contains(out, banned) {
			t.Errorf("Progress no debe contener %q:\n%s", banned, out)
		}
	}
}

func TestErrorMinimal(t *testing.T) {
	if Error("algo falló") != "❌ algo falló" {
		t.Errorf("Error: %q", Error("algo falló"))
	}
}
