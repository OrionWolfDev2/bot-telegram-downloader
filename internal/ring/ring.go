// Package ring implementa un búfer de reordenación acotado que conecta
// una descarga paralela (escrituras io.WriterAt fuera de orden) con una
// lectura secuencial (el uploader de gotd), limitando la memoria usada
// a ~slots×512 KB por transferencia.
package ring

import (
	"errors"
	"io"
	"sync"
)

// Ring es el búfer de reordenación entre descarga paralela y subida.
//
// El archivo se divide en partes de partSize. La parte p vive en el slot
// p % slots. Un escritor puede escribir en la parte p cuando su slot está
// libre (la parte anterior que lo ocupaba ya fue leída) o ya contiene p.
// El lector consume las partes estrictamente en orden 0,1,2,…
type Ring struct {
	mu   sync.Mutex
	cond *sync.Cond

	partSize int64
	nParts   int
	size     int64
	slots    int

	buf      [][]byte // slot → buffer de partSize bytes
	slotPart []int    // slot → parte que contiene (-1 = nunca usada)
	filled   []int64  // parte → bytes escritos
	partLen  []int64  // parte → bytes esperados

	readPart int   // parte actual del lector
	readOff  int64 // offset del lector dentro de la parte actual

	dlBytes int64 // bytes escritos (descargados)
	ulBytes int64 // bytes leídos (consumidos por el uploader)

	err  error // error terminal: aborta lecturas y escrituras
	done bool  // la descarga terminó (sin error)
}

// New crea un Ring para un archivo de `size` bytes con partes de
// `partSize` y una ventana de `slots` ranuras.
func New(size, partSize int64, slots int) *Ring {
	if partSize <= 0 {
		panic("ring: partSize debe ser > 0")
	}
	nParts := int((size + partSize - 1) / partSize)
	if nParts < 1 {
		nParts = 1
	}
	if slots > nParts {
		slots = nParts
	}
	if slots < 1 {
		slots = 1
	}
	r := &Ring{
		partSize: partSize,
		nParts:   nParts,
		size:     size,
		slots:    slots,
		buf:      make([][]byte, slots),
		slotPart: make([]int, slots),
		filled:   make([]int64, nParts),
		partLen:  make([]int64, nParts),
	}
	r.cond = sync.NewCond(&r.mu)
	for i := range r.buf {
		r.buf[i] = make([]byte, partSize)
		r.slotPart[i] = -1
	}
	for i := 0; i < nParts; i++ {
		l := size - int64(i)*partSize
		if l > partSize {
			l = partSize
		}
		r.partLen[i] = l
	}
	return r
}

// WriteAt escribe p en la posición off del archivo, repartiéndolo entre
// las partes que haga falta. Bloquea mientras el slot destino esté
// ocupado por una parte aún no leída (contrapresión). Concurrencia segura.
func (r *Ring) WriteAt(p []byte, off int64) (int, error) {
	written := 0
	for len(p) > 0 {
		part := int(off / r.partSize)
		if part < 0 || part >= r.nParts {
			return written, io.ErrShortWrite
		}
		inOff := off % r.partSize
		n := r.partLen[part] - inOff
		if int64(len(p)) < n {
			n = int64(len(p))
		}
		if n <= 0 {
			return written, io.ErrShortWrite
		}
		s := part % r.slots

		r.mu.Lock()
		// Un escritor solo puede reclamar el slot para la parte `part` si
		// la parte anterior de su clase (part-slots) ya fue consumida por
		// el lector. Sin esta regla, un escritor de una parte futura
		// podría robar el slot antes de que la parte anterior de la misma
		// clase se escriba, dejándola esperando para siempre (inanición).
		for r.err == nil &&
			r.slotPart[s] != part && r.readPart <= part-r.slots {
			r.cond.Wait()
		}
		if r.err != nil {
			err := r.err
			r.mu.Unlock()
			return written, err
		}
		if r.slotPart[s] != part {
			// Slot reciclado: la parte anterior de la clase fue consumida.
			r.slotPart[s] = part
			r.filled[part] = 0
		}
		copy(r.buf[s][inOff:inOff+n], p[:n])
		r.filled[part] += n
		r.dlBytes += n
		r.cond.Broadcast()
		r.mu.Unlock()

		p = p[n:]
		off += n
		written += int(n)
	}
	return written, nil
}

// Read lee secuencialmente los bytes del archivo en orden, bloqueando
// hasta que haya datos de la parte actual. Implementa io.Reader.
func (r *Ring) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		if r.err != nil {
			return 0, r.err
		}
		if r.readPart >= r.nParts {
			return 0, io.EOF
		}
		avail := r.filled[r.readPart] - r.readOff
		if avail > 0 {
			n := int64(len(p))
			if n > avail {
				n = avail
			}
			s := r.readPart % r.slots
			copy(p, r.buf[s][r.readOff:r.readOff+n])
			r.readOff += n
			r.ulBytes += n
			if r.readOff >= r.partLen[r.readPart] {
				r.readPart++
				r.readOff = 0
				r.cond.Broadcast() // libera el slot para el escritor
			}
			return int(n), nil
		}
		r.cond.Wait()
	}
}

// Complete marca que la descarga terminó con éxito (todas las partes
// escritas). Desbloquea al lector si esperaba más datos.
func (r *Ring) Complete() {
	r.mu.Lock()
	r.done = true
	r.cond.Broadcast()
	r.mu.Unlock()
}

// Fail marca un error terminal: escrituras y lecturas pendientes se
// abortan con ese error.
func (r *Ring) Fail(err error) {
	if err == nil {
		err = errors.New("transferencia cancelada")
	}
	r.mu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.cond.Broadcast()
	r.mu.Unlock()
}

// Stats devuelve (bytesDescargados, bytesSubidos) hasta el momento.
func (r *Ring) Stats() (dl, ul int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dlBytes, r.ulBytes
}

// Size devuelve el tamaño total del archivo.
func (r *Ring) Size() int64 { return r.size }

// NParts devuelve el número de partes del archivo.
func (r *Ring) NParts() int { return r.nParts }
