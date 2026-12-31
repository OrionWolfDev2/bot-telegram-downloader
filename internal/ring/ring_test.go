package ring

import (
	"bytes"
	"crypto/rand"
	"io"
	"math/big"
	"sync"
	"testing"
	"time"
)

// datos deterministas para verificación.
func testData(size int64) []byte {
	b := make([]byte, size)
	_, _ = rand.Read(b)
	return b
}

func TestRingSequentialOrder(t *testing.T) {
	size := int64(512*1024*10 + 123) // 10 partes y pico
	r := New(size, 512*1024, 8)
	data := testData(size)

	// escritura en orden
	go func() {
		_, err := r.WriteAt(data, 0)
		if err != nil {
			t.Errorf("WriteAt: %v", err)
		}
		r.Complete()
	}()

	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(out, data) {
		t.Fatalf("contenido distinto: leídos %d bytes", len(out))
	}
	dl, ul := r.Stats()
	if dl != size || ul != size {
		t.Fatalf("stats: dl=%d ul=%d, esperaba %d", dl, ul, size)
	}
}

func TestRingRandomOrderConcurrent(t *testing.T) {
	size := int64(512 * 1024 * 40) // 40 partes
	slots := 6                     // ventana menor que el archivo
	r := New(size, 512*1024, slots)
	data := testData(size)

	// 8 escritores concurrentes escribiendo rangos disjuntos desordenados.
	nParts := r.NParts()
	workers := 8
	per := (nParts + workers - 1) / workers
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for p := w * per; p < nParts && p < (w+1)*per; p++ {
				off := int64(p) * 512 * 1024
				end := off + 512*1024
				if end > size {
					end = size
				}
				// pausa aleatoria para entrelazar
				n, _ := rand.Int(rand.Reader, big.NewInt(50))
				time.Sleep(time.Duration(n.Int64()) * time.Millisecond / 10)
				if _, err := r.WriteAt(data[off:end], off); err != nil {
					t.Errorf("WriteAt(%d): %v", off, err)
					return
				}
			}
		}(w)
	}

	// lector secuencial concurrente
	var out []byte
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		var err error
		out, err = io.ReadAll(r)
		if err != nil {
			t.Errorf("ReadAll: %v", err)
		}
	}()

	wg.Wait()
	r.Complete()
	<-readDone

	if !bytes.Equal(out, data) {
		t.Fatalf("contenido distinto tras escritura desordenada (len=%d)", len(out))
	}
}

// Nota de contrato: el Ring exige que los escritores progresen
// colectivamente hacia adelante (cada parte se reclama solo cuando su
// antecesora de clase fue consumida). Es lo que garantizan las descargas
// por rangos de gotd. Un escritor puramente inverso necesitaría el
// archivo completo en memoria, fuera del contrato del búfer acotado.

func TestRingStridedInterleaved(t *testing.T) {
	// Workers con partes intercaladas (p ≡ w mod workers): máxima
	// competencia por clases de slot compartidas.
	size := int64(512 * 1024 * 24) // 24 partes
	r := New(size, 512*1024, 3)    // 3 slots: clases muy compartidas
	data := testData(size)
	nParts := r.NParts()
	workers := 8

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for p := w; p < nParts; p += workers {
				off := int64(p) * 512 * 1024
				end := off + 512*1024
				if end > size {
					end = size
				}
				if _, err := r.WriteAt(data[off:end], off); err != nil {
					t.Errorf("WriteAt(%d): %v", off, err)
					return
				}
			}
		}(w)
	}

	out := make(chan []byte, 1)
	go func() {
		b, err := io.ReadAll(r)
		if err != nil {
			t.Errorf("ReadAll: %v", err)
		}
		out <- b
	}()

	wg.Wait()
	r.Complete()
	got := <-out
	if !bytes.Equal(got, data) {
		t.Fatal("contenido distinto con escritura intercalada por clases")
	}
}

func TestRingBackpressure(t *testing.T) {
	// Ventana de 2 slots para 20 partes: el escritor debe bloquearse
	// hasta que el lector avanza; sin interbloqueo y datos intactos.
	size := int64(1024 * 1024 * 10) // 20 partes de 512 KB
	r := New(size, 512*1024, 2)
	data := testData(size)

	writeDone := make(chan error, 1)
	go func() {
		_, err := r.WriteAt(data, 0)
		r.Complete()
		writeDone <- err
	}()

	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if !bytes.Equal(out, data) {
		t.Fatal("contenido distinto con ventana de 2 slots")
	}
}

func TestRingPartialWritesAcrossParts(t *testing.T) {
	// Escrituras que cruzan fronteras de parte con offsets raros.
	size := int64(512*1024*3 + 777)
	r := New(size, 512*1024, 4)
	data := testData(size)

	// escribe en bloques de 300 KB desalineados
	go func() {
		off := int64(0)
		for off < size {
			end := off + 300*1024
			if end > size {
				end = size
			}
			if _, err := r.WriteAt(data[off:end], off); err != nil {
				t.Errorf("WriteAt: %v", err)
			}
			off = end
		}
		r.Complete()
	}()

	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(out, data) {
		t.Fatal("contenido distinto con escrituras desalineadas")
	}
}

func TestRingFailUnblocksReader(t *testing.T) {
	size := int64(512 * 1024 * 10)
	r := New(size, 512*1024, 4)

	writeBlocked := make(chan struct{})
	go func() {
		go func() {
			// escribe una parte y deja el resto sin datos
			chunk := make([]byte, 512*1024)
			if _, err := r.WriteAt(chunk, 0); err != nil {
				t.Errorf("WriteAt: %v", err)
			}
			close(writeBlocked)
		}()
		time.Sleep(100 * time.Millisecond)
		r.Fail(io.ErrUnexpectedEOF)
	}()

	<-writeBlocked
	buf := make([]byte, 512*1024)
	if _, err := r.Read(buf); err != nil {
		t.Errorf("primera lectura debía funcionar: %v", err)
	}
	// La siguiente debe abortar con el error, no colgarse.
	done := make(chan error, 1)
	go func() {
		_, err := r.Read(buf)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || err == io.EOF {
			t.Fatalf("esperaba error de abort, obtuve %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("el lector quedó bloqueado tras Fail")
	}
}

func TestRingEOF(t *testing.T) {
	r := New(100, 512*1024, 4)
	go func() {
		_, _ = r.WriteAt(make([]byte, 100), 0)
		r.Complete()
	}()
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(out) != 100 {
		t.Fatalf("len=%d, esperaba 100", len(out))
	}
}

func TestRingPartLens(t *testing.T) {
	r := New(512*1024*3+100, 512*1024, 8)
	if r.NParts() != 4 {
		t.Fatalf("partes=%d, esperaba 4", r.NParts())
	}
	if r.partLen[3] != 100 {
		t.Fatalf("última parte=%d, esperaba 100", r.partLen[3])
	}
}
