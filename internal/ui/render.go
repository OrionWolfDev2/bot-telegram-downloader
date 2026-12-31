// Package ui renderiza los mensajes de estado del bot: minimalistas,
// una línea por concepto, sin adornos.
package ui

import (
	"fmt"
	"strings"
	"time"
)

// Estado de una transferencia para renderizar.
type State struct {
	FileName string
	Size     int64
	DLBytes  int64
	ULBytes  int64
	DLRate   float64 // bytes/s
	ULRate   float64 // bytes/s
	Elapsed  time.Duration
}

// HumanBytes formatea n bytes de forma compacta (KB/MB/GB).
func HumanBytes(n float64) string {
	for _, u := range []string{"B", "KB", "MB", "GB"} {
		if n < 1024 {
			return fmt.Sprintf("%.1f %s", n, u)
		}
		n /= 1024
	}
	return fmt.Sprintf("%.1f TB", n)
}

// HumanRate formatea una velocidad en bytes/s.
func HumanRate(bps float64) string { return HumanBytes(bps) + "/s" }

// HumanDur formatea una duración como mm:ss o h:mm:ss.
func HumanDur(d time.Duration) string {
	s := int(d.Seconds())
	if s < 0 {
		s = 0
	}
	h, rem := s/3600, s%3600
	m, sec := rem/60, rem%60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, sec)
	}
	return fmt.Sprintf("%02d:%02d", m, sec)
}

// Bar renderiza una barra de progreso con bloques ━ y ░.
func Bar(frac float64, width int) string {
	if frac < 0 {
		frac = 0
	}
	if frac > 1 {
		frac = 1
	}
	filled := int(frac*float64(width) + 0.5)
	if filled > width {
		filled = width
	}
	return strings.Repeat("━", filled) + strings.Repeat("░", width-filled)
}

func pct(frac float64) string {
	return fmt.Sprintf("%.0f%%", frac*100)
}

// Welcome es el mensaje de /start.
func Welcome() string {
	return "👋 Bot descargador de Telegram.\n\n" +
		"Envíame un enlace a un mensaje con archivo:\n" +
		"https://t.me/c/<chat>/<id>\n\n" +
		"y te devuelvo el archivo aquí mismo ⚡"
}

// Resolving renderiza el estado inicial.
func Resolving() string {
	return "🔎 resolviendo…"
}

// Queued renderiza el estado de cola.
func Queued(n int) string {
	if n > 0 {
		return fmt.Sprintf("⏳ en cola (%d activas)…", n)
	}
	return "⏳ en cola…"
}

// Progress renderiza el mensaje de progreso minimalista.
func Progress(s State) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("%s · %s\n", s.FileName, HumanBytes(float64(s.Size))))

	dlFrac, ulFrac := 0.0, 0.0
	if s.Size > 0 {
		dlFrac = float64(s.DLBytes) / float64(s.Size)
		ulFrac = float64(s.ULBytes) / float64(s.Size)
	}
	b.WriteString(fmt.Sprintf("⬇ %s %s · %s\n",
		Bar(dlFrac, 10), pct(dlFrac), HumanRate(s.DLRate)))
	b.WriteString(fmt.Sprintf("⬆ %s %s · %s",
		Bar(ulFrac, 10), pct(ulFrac), HumanRate(s.ULRate)))

	// ETA: descarga+subida restantes contra el ritmo combinado.
	rate := s.DLRate + s.ULRate
	if rate > 1 {
		remaining := 2*s.Size - s.DLBytes - s.ULBytes
		if remaining < 0 {
			remaining = 0
		}
		eta := time.Duration(float64(remaining) / rate * float64(time.Second))
		b.WriteString(fmt.Sprintf("\n⏳ %s", HumanDur(eta)))
	}
	return b.String()
}

// Error renderiza un error.
func Error(msg string) string {
	return "❌ " + msg
}
