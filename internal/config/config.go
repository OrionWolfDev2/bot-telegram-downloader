// Package config carga la configuración del bot desde variables de
// entorno. Los cuatro primeros valores son los secrets del repositorio;
// el resto tiene valores por defecto afinados tras benchmarks.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config es la configuración del bot.
type Config struct {
	APIID       int
	APIHash     string
	BOTToken    string
	USERSession string

	DLThreads     int           // streams de descarga paralela
	ULThreads     int           // partes en vuelo por subida
	ULPool        int           // conexiones MTProto del pool de subida
	WindowSlots   int           // partes en memoria (×512 KB)
	MaxTransfers  int           // transferencias simultáneas
	ProgressEvery time.Duration // intervalo de edición del progreso
	SessionDir    string        // directorio de estado del bot
}

func getInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func getFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			return f
		}
	}
	return def
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Load lee la configuración del entorno, con valores por defecto.
func Load() Config {
	apiID, _ := strconv.Atoi(os.Getenv("API_ID"))
	return Config{
		APIID:         apiID,
		APIHash:       os.Getenv("API_HASH"),
		BOTToken:      os.Getenv("BOT_TOKEN"),
		USERSession:   os.Getenv("USER_SESSION"),
		DLThreads:     getInt("DL_THREADS", 8),
		ULThreads:     getInt("UL_THREADS", 8),
		ULPool:        getInt("UL_POOL", 8),
		WindowSlots:   getInt("WINDOW_SLOTS", 48),
		MaxTransfers:  getInt("MAX_TRANSFERS", 2),
		ProgressEvery: time.Duration(getFloat("PROGRESS_EVERY", 2.5) * float64(time.Second)),
		SessionDir:    getenv("SESSION_DIR", "state"),
	}
}

// Validate comprueba que los secrets obligatorios estén presentes.
func (c Config) Validate() error {
	missing := make([]string, 0, 4)
	if c.APIID == 0 {
		missing = append(missing, "API_ID")
	}
	if c.APIHash == "" {
		missing = append(missing, "API_HASH")
	}
	if c.BOTToken == "" {
		missing = append(missing, "BOT_TOKEN")
	}
	if c.USERSession == "" {
		missing = append(missing, "USER_SESSION")
	}
	if len(missing) > 0 {
		return fmt.Errorf("variables de entorno obligatorias ausentes: %v", missing)
	}
	return nil
}
