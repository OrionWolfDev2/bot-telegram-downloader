// Package ui renderiza los mensajes de estado del bot con un diseño
// futurista: barras de progreso ⬇/⬆ con velocidad instantánea, ETA y
// resumen final.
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
	Queued   int // >0 si está en cola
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
	return fmt.Sprintf("%5.1f%%", frac*100)
}

// Resolving renderiza el estado inicial.
func Resolving() string {
	return "🔎 Resolviendo enlace…"
}

// Queued renderiza el estado de cola.
func Queued(n int) string {
	if n > 0 {
		return fmt.Sprintf("⏳ En cola… (%d transferencias activas)", n)
	}
	return "⏳ En cola…"
}

// Uploading renderiza el estado de publicación.
func Uploading() string { return "📤 Publicando…" }

// Progress renderiza el mensaje de progreso futurista.
func Progress(s State) string {
	var b strings.Builder
	b.WriteString("╭┈┈┈ ⚡ TURBO TRANSFER ⚡ ┈┈┈╮\n\n")
	b.WriteString(fmt.Sprintf("📦 %s\n", s.FileName))
	b.WriteString(fmt.Sprintf("📏 %s\n\n", HumanBytes(float64(s.Size))))

	dlFrac, ulFrac := 0.0, 0.0
	if s.Size > 0 {
		dlFrac = float64(s.DLBytes) / float64(s.Size)
		ulFrac = float64(s.ULBytes) / float64(s.Size)
	}

	b.WriteString(fmt.Sprintf("⬇ %s %s\n", Bar(dlFrac, 16), pct(dlFrac)))
	b.WriteString(fmt.Sprintf("  ⏱ %s · %s\n\n", HumanRate(s.DLRate), HumanBytes(float64(s.DLBytes))))

	b.WriteString(fmt.Sprintf("⬆ %s %s\n", Bar(ulFrac, 16), pct(ulFrac)))
	b.WriteString(fmt.Sprintf("  ⏱ %s · %s\n\n", HumanRate(s.ULRate), HumanBytes(float64(s.ULBytes))))

	// ETA: descarga+subida restantes contra el ritmo combinado.
	var eta time.Duration
	rate := s.DLRate + s.ULRate
	if rate > 1 {
		remaining := 2*s.Size - s.DLBytes - s.ULBytes
		if remaining < 0 {
			remaining = 0
		}
		eta = time.Duration(float64(remaining) / rate * float64(time.Second))
	} else {
		eta = -1
	}
	line := fmt.Sprintf("🕒 %s", HumanDur(s.Elapsed))
	if eta >= 0 {
		line += fmt.Sprintf(" · ⏳ queda %s", HumanDur(eta))
	}
	b.WriteString(line)
	return b.String()
}

// Done renderiza el mensaje de finalización.
func Done(s State) string {
	var b strings.Builder
	b.WriteString("╭┈┈ ✅ TRANSFERENCIA COMPLETADA ┈┈╮\n\n")
	b.WriteString(fmt.Sprintf("📦 %s · %s\n\n", s.FileName, HumanBytes(float64(s.Size))))

	avgDL, avgUL := 0.0, 0.0
	if s.Elapsed > 0 {
		avgDL = float64(s.DLBytes) / s.Elapsed.Seconds()
		avgUL = float64(s.ULBytes) / s.Elapsed.Seconds()
	}
	b.WriteString(fmt.Sprintf("⬇ %s · ⬆ %s\n", HumanRate(avgDL), HumanRate(avgUL)))
	b.WriteString(fmt.Sprintf("🕒 %s · ⚡ motor gotd\n", HumanDur(s.Elapsed)))
	return b.String()
}

// Error renderiza un error.
func Error(msg string) string {
	return "❌ Error\n" + msg
}
