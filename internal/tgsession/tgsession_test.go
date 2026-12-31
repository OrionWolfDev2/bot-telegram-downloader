package tgsession

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"net"
	"testing"
)

// buildTelethon construye una sesión string de Telethon sintética con el
// formato '>B4sH256s' (dc, ip, puerto, clave) y prefijo de versión '1'.
func buildTelethon(dc byte, ip string, port uint16, key []byte) string {
	ipBytes := net.ParseIP(ip).To4()
	buf := make([]byte, 0, 1+len(ipBytes)+2+len(key))
	buf = append(buf, dc)
	buf = append(buf, ipBytes...)
	var p [2]byte
	binary.BigEndian.PutUint16(p[:], port)
	buf = append(buf, p[:]...)
	buf = append(buf, key...)
	return "1" + base64.URLEncoding.EncodeToString(buf)
}

func TestLoadTelethon(t *testing.T) {
	key := make([]byte, 256)
	for i := range key {
		key[i] = byte(i)
	}
	s := buildTelethon(2, "149.154.167.51", 443, key)

	d, err := Load(s)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if d.DC != 2 {
		t.Errorf("DC=%d, esperaba 2", d.DC)
	}
	if d.Addr != "149.154.167.51:443" {
		t.Errorf("Addr=%q", d.Addr)
	}
	if len(d.AuthKey) != 256 || d.AuthKey[255] != 255 {
		t.Errorf("AuthKey mal decodificada")
	}
	if len(d.AuthKeyID) != 8 {
		t.Errorf("AuthKeyID=%d bytes", len(d.AuthKeyID))
	}
}

func TestGotdRoundTrip(t *testing.T) {
	key := make([]byte, 256)
	for i := range key {
		key[i] = byte(255 - i)
	}
	s := buildTelethon(1, "149.154.175.59", 443, key)

	out, d, err := Convert(s)
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	if d.DC != 1 {
		t.Errorf("DC=%d", d.DC)
	}

	// La sesión gotd debe cargar de vuelta a los mismos datos.
	d2, err := Load(out)
	if err != nil {
		t.Fatalf("Load gotd: %v", err)
	}
	if d2.DC != d.DC || d2.Addr != d.Addr {
		t.Errorf("round trip: DC %d/%d Addr %q/%q", d2.DC, d.DC, d2.Addr, d.Addr)
	}
	if string(d2.AuthKey) != string(d.AuthKey) {
		t.Error("AuthKey no coincide en round trip")
	}
}

func TestStoreInto(t *testing.T) {
	key := make([]byte, 256)
	s := buildTelethon(4, "149.154.167.91", 443, key)

	st, err := StoreInto(context.Background(), s)
	if err != nil {
		t.Fatalf("StoreInto: %v", err)
	}
	raw, err := st.LoadSession(context.Background())
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if len(raw) == 0 {
		t.Fatal("sesión almacenada vacía")
	}
}

func TestLoadInvalid(t *testing.T) {
	if _, err := Load(""); err == nil {
		t.Error("sesión vacía debe fallar")
	}
	if _, err := Load("garbage-not-a-session"); err == nil {
		t.Error("formato desconocido debe fallar")
	}
	if _, err := Load("gotd1:!!!no-base64!!!"); err == nil {
		t.Error("gotd inválido debe fallar")
	}
}
