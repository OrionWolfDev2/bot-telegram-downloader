// Package tgsession carga sesiones en formato Telethon (string session)
// o en el formato nativo de gotd, y genera sesión strings de gotd.
package tgsession

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/go-faster/errors"

	"github.com/gotd/td/session"
)

// Prefix de la sesión string de gotd producida por este paquete:
// "gotd1:" + base64url(JSON {"Version":1,"Data":{...}}), el mismo JSON
// que session.FileStorage guarda en disco.
const gotdPrefix = "gotd1:"

// storedSession refleja el formato JSON de session.FileStorage.
type storedSession struct {
	Version int
	Data    session.Data
}

// Load decodifica una sesión string en cualquier formato soportado:
//
//   - gotd1:…            → formato gotd de este paquete
//   - "1…" (Telethon)    → decodificación nativa de gotd
//   - Pyrogram / GramJS  → decodificación nativa de gotd (auto-detección)
//
// Devuelve el *session.Data listo para guardarse en un session.Storage.
func Load(s string) (*session.Data, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, errors.New("sesión vacía")
	}
	if after, ok := strings.CutPrefix(s, gotdPrefix); ok {
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(after))
		if err != nil {
			return nil, errors.Wrap(err, "decodificar base64 de sesión gotd")
		}
		var v storedSession
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, errors.Wrap(err, "decodificar JSON de sesión gotd")
		}
		if v.Version < 1 || v.Data.AuthKey == nil {
			return nil, errors.New("sesión gotd inválida")
		}
		return &v.Data, nil
	}
	// Auto-detección: Telethon / GramJS / Pyrogram / gogram.
	d, err := session.StringSession(s)
	if err != nil {
		return nil, errors.Wrap(err, "sesión en formato desconocido")
	}
	return d, nil
}

// EncodeGotd serializa un session.Data como sesión string de gotd
// ("gotd1:" + base64url del JSON de FileStorage).
func EncodeGotd(d *session.Data) (string, error) {
	raw, err := json.Marshal(storedSession{Version: 1, Data: *d})
	if err != nil {
		return "", errors.Wrap(err, "serializar sesión")
	}
	return gotdPrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

// Convert lee una sesión string en cualquier formato soportado y devuelve
// la sesión string de gotd equivalente.
func Convert(s string) (string, *session.Data, error) {
	d, err := Load(s)
	if err != nil {
		return "", nil, err
	}
	out, err := EncodeGotd(d)
	if err != nil {
		return "", nil, err
	}
	return out, d, nil
}

// StoreInto guarda la sesión decodificada en un StorageMemory.
func StoreInto(ctx context.Context, s string) (*session.StorageMemory, error) {
	d, err := Load(s)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(storedSession{Version: 1, Data: *d})
	if err != nil {
		return nil, err
	}
	st := &session.StorageMemory{}
	if err := st.StoreSession(ctx, raw); err != nil {
		return nil, err
	}
	return st, nil
}
