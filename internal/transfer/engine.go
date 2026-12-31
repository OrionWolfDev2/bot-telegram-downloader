// Package transfer implementa el motor del bot: recibe enlaces t.me,
// resuelve el mensaje origen con la cuenta usuario, descarga el archivo
// en paralelo, lo sube entrelazado (la subida empieza mientras la
// descarga continúa) y lo publica en el chat del enlace con progreso
// futurista en tiempo real.
package transfer

import (
	"context"
	"fmt"
	"regexp"
	"math/rand"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/go-faster/errors"
	"golang.org/x/sync/errgroup"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/bot"
	"github.com/gotd/td/telegram/downloader/fileref"
	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/config"
	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/ring"
	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/ui"
)

const (
	partSize        = 512 * 1024       // 512 KB: tamaño máximo de parte de subida
	maxCaption      = 1024             // límite de caption de Telegram
	botUploadLimit  = int64(1950 << 20) // bots: ~2 GB (margen de seguridad)
	userUploadLimit = int64(2 << 30)    // usuarios: 2 GB
	premiumLimit    = int64(4 << 30)    // premium: 4 GB
	bigUploadLimit  = int64(10 << 20)   // umbral subida pequeña/grande de Telegram
)

var linkRe = regexp.MustCompile(`https?://t\.me/(?:c/)?([^/\s]+)/(\d+)`)

// Link es un enlace t.me parseado.
type Link struct {
	Chat   string // username o id numérico (sin -100)
	MsgID  int
	IsID   bool // true si es t.me/c/<id>/<msg>
}

// ParseLink busca un enlace t.me en el texto del mensaje.
func ParseLink(s string) *Link {
	m := linkRe.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return nil
	}
	chat, isID := m[1], false
	// t.me/c/<id>/… → id numérico de canal/supergupo
	if chat == "c" {
		return nil
	}
	if isAllDigits(chat) {
		isID = true
	}
	return &Link{Chat: chat, MsgID: atoi(m[2]), IsID: isID}
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return n
		}
		n = n*10 + int(c-'0')
	}
	return n
}

// Engine orquesta las transferencias.
type Engine struct {
	cfg   config.Config
	user  *telegram.Client
	userA *tg.Client
	bot   *bot.Bot

	userReady chan struct{} // cerrado cuando la cuenta usuario está lista

	dialogsMu sync.RWMutex
	dialogs   map[int64]tg.InputPeerClass // id → peer (vista de la cuenta usuario)

	userPremium bool

	sem chan struct{} // límite de transferencias simultáneas

	activeMu sync.Mutex
	active   map[string]struct{} // transferencias en curso (dedup)

	botPoolOnce  sync.Once
	botPool      telegram.CloseInvoker
	botPoolErr   error
	userPoolOnce sync.Once
	userPool     telegram.CloseInvoker
	userPoolErr  error
}

// New crea el motor.
func New(cfg config.Config, user *telegram.Client, b *bot.Bot) *Engine {
	return &Engine{
		cfg:       cfg,
		user:      user,
		userA:     user.API(),
		bot:       b,
		userReady: make(chan struct{}),
		dialogs:   make(map[int64]tg.InputPeerClass),
		sem:       make(chan struct{}, cfg.MaxTransfers),
		active:    make(map[string]struct{}),
	}
}

// InitUser prepara la cuenta usuario: verifica autorización, detecta
// premium y escanea los diálogos para poder resolver chats por id.
// Debe llamarse dentro del callback Run del cliente usuario.
func (e *Engine) InitUser(ctx context.Context) error {
	defer close(e.userReady)

	status, err := e.user.Auth().Status(ctx)
	if err != nil {
		return errors.Wrap(err, "estado de autorización de la cuenta usuario")
	}
	if !status.Authorized {
		return errors.New("la sesión usuario no está autorizada (¿USER_SESSION inválido?)")
	}
	if u := status.User; u != nil {
		e.userPremium = u.Premium
	}

	if err := e.scanDialogs(ctx); err != nil {
		// No es fatal: solo fallará la resolución de chats por id numérico.
		fmt.Printf("[user] aviso: escaneo de diálogos falló: %v\n", err)
	}
	fmt.Printf("[user] sesión OK (premium=%v, %d diálogos cacheados)\n",
		e.userPremium, len(e.dialogs))
	return nil
}

// scanDialogs pagina messages.getDialogs y cachea los pares.
func (e *Engine) scanDialogs(ctx context.Context) error {
	const limit = 100
	var offsetPeer tg.InputPeerClass = &tg.InputPeerEmpty{}
	offsetID, offsetDate := 0, 0
	total, seen := -1, 0
	for page := 0; page < 60; page++ {
		res, err := e.userA.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
			OffsetDate: offsetDate,
			OffsetID:   offsetID,
			OffsetPeer: offsetPeer,
			Limit:      limit,
			Hash:       0,
		})
		if err != nil {
			return err
		}
		var (
			dialogs []tg.DialogClass
			users   []tg.UserClass
			chats   []tg.ChatClass
		)
		switch d := res.(type) {
		case *tg.MessagesDialogs:
			dialogs, users, chats = d.Dialogs, d.Users, d.Chats
		case *tg.MessagesDialogsSlice:
			dialogs, users, chats = d.Dialogs, d.Users, d.Chats
			total = d.Count
		case *tg.MessagesDialogsNotModified:
			return nil
		default:
			return nil
		}
		before := len(e.dialogs)
		e.storeEntities(users, chats)
		if len(dialogs) == 0 {
			return nil
		}
		seen += len(dialogs)

		// Avanza la paginación usando el último diálogo de la página.
		if d, ok := dialogs[len(dialogs)-1].(*tg.Dialog); ok {
			offsetID, offsetDate = d.TopMessage, 0
			if p, ok := e.peerByID(peerID(d.Peer)); ok && p != nil {
				offsetPeer = p
			}
		}
		if len(dialogs) < limit {
			return nil
		}
		if len(e.dialogs) == before && page > 0 {
			return nil // sin progreso: evita bucles infinitos
		}
		if total >= 0 && seen >= total {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	return nil
}

func peerID(p tg.PeerClass) int64 {
	switch v := p.(type) {
	case *tg.PeerUser:
		return v.UserID
	case *tg.PeerChat:
		return v.ChatID
	case *tg.PeerChannel:
		return v.ChannelID
	}
	return 0
}

func (e *Engine) storeEntities(users []tg.UserClass, chats []tg.ChatClass) {
	e.dialogsMu.Lock()
	defer e.dialogsMu.Unlock()
	for _, u := range users {
		if user, ok := u.(*tg.User); ok && user.AccessHash != 0 {
			e.dialogs[user.ID] = &tg.InputPeerUser{UserID: user.ID, AccessHash: user.AccessHash}
		}
	}
	for _, c := range chats {
		switch ch := c.(type) {
		case *tg.Chat:
			e.dialogs[ch.ID] = &tg.InputPeerChat{ChatID: ch.ID}
		case *tg.Channel:
			e.dialogs[ch.ID] = &tg.InputPeerChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash}
		}
	}
}

// peerByID devuelve el InputPeer (vista usuario) de un id conocido.
func (e *Engine) peerByID(id int64) (tg.InputPeerClass, bool) {
	e.dialogsMu.RLock()
	defer e.dialogsMu.RUnlock()
	p, ok := e.dialogs[id]
	return p, ok
}

// ───────────────────────── handler ─────────────────────────

// OnNewMessage procesa mensajes nuevos del bot (enlaces t.me).
// Cubre tanto chats normales (UpdateNewMessage) como canales y
// supergrupos (UpdateNewChannelMessage, el caso habitual).
func (e *Engine) OnNewMessage(ctx context.Context, ent tg.Entities, msg tg.MessageClass) error {
	m, ok := msg.(*tg.Message)
	if !ok || m.Out {
		return nil
	}
	peer, ok := inputPeerFromEntities(ent, m.PeerID)
	if !ok {
		return nil
	}
	text := m.Message

	if text == "/start" || text == "/help" {
		_, _ = e.sendText(ctx, peer, m.ID, ui.Welcome())
		return nil
	}
	if strings.HasPrefix(text, "/ping") {
		_, _ = e.sendText(ctx, peer, m.ID, "🏓 pong")
		return nil
	}

	link := ParseLink(text)
	if link == nil {
		return nil
	}

	// El handler corre dentro del manager de updates: lanzar en goroutine.
	go func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Printf("[panic] %v\n%s\n", r, debug.Stack())
			}
		}()
		e.handle(context.WithoutCancel(ctx), peer, m.ID, link)
	}()
	return nil
}

// HookNewMessage adapta el handler para el dispatcher de UpdateNewMessage.
func (e *Engine) HookNewMessage() tg.NewMessageHandler {
	return func(ctx context.Context, ent tg.Entities, u *tg.UpdateNewMessage) error {
		return e.OnNewMessage(ctx, ent, u.Message)
	}
}

// HookNewChannelMessage adapta el handler para canales/supergrupos.
func (e *Engine) HookNewChannelMessage() tg.NewChannelMessageHandler {
	return func(ctx context.Context, ent tg.Entities, u *tg.UpdateNewChannelMessage) error {
		return e.OnNewMessage(ctx, ent, u.Message)
	}
}

func inputPeerFromEntities(e tg.Entities, peerID tg.PeerClass) (tg.InputPeerClass, bool) {
	switch p := peerID.(type) {
	case *tg.PeerUser:
		if u, ok := e.Users[p.UserID]; ok && u != nil {
			return u.AsInputPeer(), true
		}
	case *tg.PeerChat:
		return &tg.InputPeerChat{ChatID: p.ChatID}, true
	case *tg.PeerChannel:
		if c, ok := e.Channels[p.ChannelID]; ok && c != nil {
			return c.AsInputPeer(), true
		}
	}
	return nil, false
}

// handle ejecuta una transferencia completa.
func (e *Engine) handle(ctx context.Context, target tg.InputPeerClass, triggerID int, link *Link) {
	key := fmt.Sprintf("%s:%d", link.Chat, link.MsgID)
	e.activeMu.Lock()
	if _, busy := e.active[key]; busy {
		e.activeMu.Unlock()
		return // ya en curso
	}
	e.active[key] = struct{}{}
	e.activeMu.Unlock()
	defer func() {
		e.activeMu.Lock()
		delete(e.active, key)
		e.activeMu.Unlock()
	}()

	status := newStatus(e, target, triggerID)
	status.edit(ctx, ui.Resolving())

	// Espera a que la cuenta usuario esté lista.
	select {
	case <-e.userReady:
	case <-ctx.Done():
		return
	}

	src, err := e.resolveSource(ctx, link)
	if err != nil {
		status.edit(ctx, ui.Error(err.Error()))
		return
	}

	if len(e.sem) > 0 {
		status.edit(ctx, ui.Queued(len(e.sem)))
	}
	e.sem <- struct{}{}
	defer func() { <-e.sem }()

	status.edit(ctx, ui.Resolving())
	e.transfer(ctx, target, triggerID, src, status)
}

// source describe el archivo de origen.
type source struct {
	peer     tg.InputPeerClass // chat de origen (vista usuario)
	msgID    int
	location tg.InputFileLocationClass
	size     int64
	name     string
	mime     string
	attrs    []tg.DocumentAttributeClass
	caption  string

	isPhoto    bool // foto: se re-publica como foto, no como documento
	mediaAttrs bool // tiene atributos de vídeo/audio: se envía como tal
}

// resolveSource resuelve el enlace a un mensaje con archivo descargable.
func (e *Engine) resolveSource(ctx context.Context, l *Link) (*source, error) {
	var peer tg.InputPeerClass
	if l.IsID {
		p, ok := e.peerByID(int64(atoi(l.Chat)))
		if !ok {
			return nil, errors.Errorf(
				"no puedo resolver el chat %s: la cuenta usuario no lo tiene en sus diálogos", l.Chat)
		}
		peer = p
	} else {
		res, err := e.userA.ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{
			Username: l.Chat,
		})
		if err != nil {
			return nil, errors.Wrap(err, "resolver @"+l.Chat)
		}
		if res.Peer == nil {
			return nil, errors.New("el enlace no apunta a un chat válido")
		}
		ent := tg.EntitiesFrom(res.Users, res.Chats)
		switch p := res.Peer.(type) {
		case *tg.PeerUser:
			if u := ent.Users[p.UserID]; u != nil {
				peer = u.AsInputPeer()
			}
		case *tg.PeerChat:
			peer = &tg.InputPeerChat{ChatID: p.ChatID}
		case *tg.PeerChannel:
			if c := ent.Channels[p.ChannelID]; c != nil {
				peer = c.AsInputPeer()
			}
		}
		if peer == nil {
			return nil, errors.New("no pude construir el peer del chat del enlace")
		}
	}

	// Obtiene el mensaje.
	msgs, err := e.getMessages(ctx, peer, l.MsgID)
	if err != nil {
		return nil, errors.Wrap(err, "obtener el mensaje origen")
	}
	if len(msgs) == 0 {
		return nil, errors.New("el mensaje origen no existe")
	}
	m, ok := msgs[0].(*tg.Message)
	if !ok {
		return nil, errors.New("el mensaje origen no es un mensaje normal")
	}
	if m.Media == nil {
		return nil, errors.New("el mensaje no contiene archivo descargable")
	}

	switch media := m.Media.(type) {
	case *tg.MessageMediaDocument:
		doc, ok := media.Document.(*tg.Document)
		if !ok {
			return nil, errors.New("el documento del mensaje está vacío")
		}
		attrs := make([]tg.DocumentAttributeClass, 0, len(doc.Attributes)+1)
		mediaAttrs := false
		for _, a := range doc.Attributes {
			if _, isName := a.(*tg.DocumentAttributeFilename); isName {
				continue
			}
			switch a.(type) {
			case *tg.DocumentAttributeVideo, *tg.DocumentAttributeAudio:
				mediaAttrs = true // se re-envía como vídeo/audio, no como archivo
			}
			attrs = append(attrs, a)
		}
		name := fileName(doc.Attributes, fmt.Sprintf("file_%d", l.MsgID))
		attrs = append(attrs, &tg.DocumentAttributeFilename{FileName: name})
		return &source{
			peer:       peer,
			msgID:      l.MsgID,
			location:   doc.AsInputDocumentFileLocation(""),
			size:       doc.Size,
			name:       name,
			mime:       doc.MimeType,
			attrs:      attrs,
			caption:    truncate(m.Message),
			mediaAttrs: mediaAttrs,
		}, nil

	case *tg.MessageMediaPhoto:
		ph, ok := media.Photo.(*tg.Photo)
		if !ok {
			return nil, errors.New("la foto del mensaje está vacía")
		}
		sizeType, size := largestPhotoSize(ph.Sizes)
		if size == 0 {
			return nil, errors.New("no pude determinar el tamaño de la foto")
		}
		name := fmt.Sprintf("photo_%d.jpg", ph.ID)
		return &source{
			peer:     peer,
			msgID:    l.MsgID,
			location: ph.AsInputPhotoFileLocation(sizeType),
			size:     size,
			name:     name,
			mime:     "image/jpeg",
			attrs:    []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: name}},
			caption:  truncate(m.Message),
			isPhoto:  true,
		}, nil

	case *tg.MessageMediaWebPage:
		return nil, errors.New("el enlace apunta a una previsualización web, no a un archivo")

	default:
		return nil, errors.New("tipo de multimedia no soportado")
	}
}

// getMessages obtiene mensajes por id según el tipo de peer.
func (e *Engine) getMessages(ctx context.Context, peer tg.InputPeerClass, id int) ([]tg.MessageClass, error) {
	ids := []tg.InputMessageClass{&tg.InputMessageID{ID: id}}
	switch p := peer.(type) {
	case *tg.InputPeerChannel:
		res, err := e.userA.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
			Channel: &tg.InputChannel{ChannelID: p.ChannelID, AccessHash: p.AccessHash},
			ID:      ids,
		})
		if err != nil {
			return nil, err
		}
		return messagesFromResult(res), nil
	default:
		res, err := e.userA.MessagesGetMessages(ctx, ids)
		if err != nil {
			return nil, err
		}
		return messagesFromResult(res), nil
	}
}

func messagesFromResult(r tg.MessagesMessagesClass) []tg.MessageClass {
	switch v := r.(type) {
	case *tg.MessagesMessages:
		return v.Messages
	case *tg.MessagesMessagesSlice:
		return v.Messages
	case *tg.MessagesChannelMessages:
		return v.Messages
	}
	return nil
}

func fileName(attrs []tg.DocumentAttributeClass, def string) string {
	for _, a := range attrs {
		if f, ok := a.(*tg.DocumentAttributeFilename); ok && f.FileName != "" {
			return f.FileName
		}
	}
	return def
}

func largestPhotoSize(sizes []tg.PhotoSizeClass) (string, int64) {
	bestType, bestArea, bestBytes := "", int64(0), int64(0)
	for _, s := range sizes {
		var area, bytes int64
		var t string
		switch v := s.(type) {
		case *tg.PhotoSize:
			t, area, bytes = v.Type, int64(v.W)*int64(v.H), int64(v.Size)
		case *tg.PhotoSizeProgressive:
			t, area = v.Type, int64(v.W)*int64(v.H)
			for _, b := range v.Sizes {
				if int64(b) > bytes {
					bytes = int64(b)
				}
			}
		default:
			continue // PhotoPathSize (vector), PhotoStrippedSize: sin datos
		}
		if area > bestArea {
			bestType, bestArea, bestBytes = t, area, bytes
		}
	}
	return bestType, bestBytes
}

func truncate(s string) string {
	if len(s) <= maxCaption {
		return s
	}
	r := []rune(s)
	if len(r) <= maxCaption {
		return s
	}
	return string(r[:maxCaption-1]) + "…"
}

// ───────────────────────── transferencia ─────────────────────────

// transfer ejecuta descarga+subida entrelazadas y publica el archivo.
func (e *Engine) transfer(ctx context.Context, target tg.InputPeerClass, triggerID int, src *source, status *status) {
	// ¿Quién sube? El bot hasta 1.9 GB; por encima, la cuenta usuario.
	var (
		upPool    tg.Invoker
		senderAPI *tg.Client
		sendPeer  tg.InputPeerClass
	)
	if src.size <= botUploadLimit {
		p, err := e.getBotPool()
		if err != nil {
			status.edit(ctx, ui.Error("pool de subida: "+err.Error()))
			return
		}
		upPool, senderAPI, sendPeer = p, e.bot.API(), target
	} else {
		limit := userUploadLimit
		if e.userPremium {
			limit = premiumLimit
		}
		if src.size > limit {
			status.edit(ctx, ui.Error(fmt.Sprintf(
				"el archivo (%s) supera el límite de %s",
				ui.HumanBytes(float64(src.size)), ui.HumanBytes(float64(limit)))))
			return
		}
		p, err := e.getUserPool()
		if err != nil {
			status.edit(ctx, ui.Error("pool de subida usuario: "+err.Error()))
			return
		}
		// El usuario publica: necesita ser miembro del chat destino.
		tp, ok := e.peerByID(peerIDFromInput(target))
		if !ok {
			status.edit(ctx, ui.Error("el archivo supera 2 GB y debe publicarlo la "+
				"cuenta usuario, que no es miembro del chat destino"))
			return
		}
		upPool, senderAPI, sendPeer = p, e.userA, tp
	}

	slots := e.cfg.WindowSlots
	if n := int((src.size + partSize - 1) / partSize); slots > n {
		slots = n
	}
	r := ring.New(src.size, partSize, slots)

	start := time.Now()
	g, gctx := errgroup.WithContext(ctx)
	var handle tg.InputFileClass // escrito por la goroutine de subida

	// Descarga paralela → escribe en el anillo fuera de orden.
	g.Go(func() error {
		defer func() {
			if rec := recover(); rec != nil {
				r.Fail(fmt.Errorf("panic en descarga: %v", rec))
			}
		}()
		_, err := e.user.Download(src.location).
			WithSize(src.size).
			WithThreads(e.cfg.DLThreads).
			WithRefresh(fileref.Message(e.userA, src.peer, src.msgID, src.location)).
			Parallel(gctx, r)
		if err != nil {
			r.Fail(err)
			return errors.Wrap(err, "descarga")
		}
		r.Complete()
		return nil
	})

	// Subida entrelazada: lee del anillo en orden, N partes en vuelo.
	// Fotos: subida "pequeña" (InputFile + md5, secuencial) porque
	// InputMediaUploadedPhoto no acepta InputFileBig. Documentos: ruta
	// "grande" (partes en cualquier orden, paralela).
	g.Go(func() error {
		defer func() {
			if rec := recover(); rec != nil {
				r.Fail(fmt.Errorf("panic en subida: %v", rec))
			}
		}()
		up := uploader.NewUploader(tg.NewClient(upPool))
		var (
			h   tg.InputFileClass
			err error
		)
		if src.isPhoto && src.size <= bigUploadLimit {
			up = up.WithThreads(1) // orden estricto para archivos pequeños
			h, err = up.Upload(gctx, uploader.NewUpload(src.name, r, src.size))
		} else {
			up = up.WithThreads(e.cfg.ULThreads)
			h, err = up.Upload(gctx, uploader.NewUpload(src.name, r, -1))
		}
		if err != nil {
			return errors.Wrap(err, "subida")
		}
		handle = h
		return nil
	})

	// Progreso en vivo.
	progressDone := make(chan struct{})
	go func() {
		defer close(progressDone)
		e.runProgress(ctx, status, src, r, start)
	}()

	err := g.Wait()
	<-progressDone

	if err != nil {
		status.edit(ctx, ui.Error(err.Error()))
		return
	}

	// Publicación del archivo (la subida ya está hecha: handle sin datos).
	if _, err := senderAPI.MessagesSendMedia(ctx, &tg.MessagesSendMediaRequest{
		Peer:     sendPeer,
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: triggerID},
		Message:  src.caption,
		Media:    mediaFromHandle(handle, src),
		RandomID: rand.Int63(),
	}); err != nil {
		status.edit(ctx, ui.Error("publicar: "+err.Error()))
		return
	}

	// Solo el archivo: el mensaje de progreso se elimina al publicar.
	status.delete(ctx)
}

// mediaFromHandle construye el InputMedia para publicar:
//   - fotos → foto (InputMediaUploadedPhoto)
//   - vídeo/audio → documento SIN force_file conservando sus atributos
//     (se muestra y reproduce como vídeo/audio)
//   - resto → archivo (force_file)
func mediaFromHandle(handle tg.InputFileClass, src *source) tg.InputMediaClass {
	if src.isPhoto {
		if f, ok := handle.(*tg.InputFile); ok {
			return &tg.InputMediaUploadedPhoto{File: f}
		}
		// foto demasiado grande para la ruta pequeña → cae a documento
	}
	return &tg.InputMediaUploadedDocument{
		File:       handle,
		MimeType:   src.mime,
		Attributes: src.attrs,
		ForceFile:  !src.mediaAttrs,
	}
}

// runProgress edita el mensaje de estado periódicamente.
func (e *Engine) runProgress(ctx context.Context, status *status, src *source, r *ring.Ring, start time.Time) {
	ticker := time.NewTicker(e.cfg.ProgressEvery)
	defer ticker.Stop()
	m := newMeter(5 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			dl, ul := r.Stats()
			s := ui.State{
				FileName: src.name,
				Size:     src.size,
				DLBytes:  dl,
				ULBytes:  ul,
				DLRate:   m.rate(time.Now(), true, dl),
				ULRate:   m.rate(time.Now(), false, ul),
				Elapsed:  time.Since(start),
			}
			status.edit(ctx, ui.Progress(s))
			if dl >= src.size && ul >= src.size {
				return
			}
		}
	}
}

func peerIDFromInput(p tg.InputPeerClass) int64 {
	switch v := p.(type) {
	case *tg.InputPeerUser:
		return v.UserID
	case *tg.InputPeerChat:
		return v.ChatID
	case *tg.InputPeerChannel:
		return v.ChannelID
	}
	return 0
}

// ───────────────────────── pools ─────────────────────────

func (e *Engine) getBotPool() (tg.Invoker, error) {
	e.botPoolOnce.Do(func() {
		e.botPool, e.botPoolErr = e.bot.Client().Pool(int64(e.cfg.ULPool))
	})
	return e.botPool, e.botPoolErr
}

func (e *Engine) getUserPool() (tg.Invoker, error) {
	e.userPoolOnce.Do(func() {
		e.userPool, e.userPoolErr = e.user.Pool(int64(e.cfg.ULPool))
	})
	return e.userPool, e.userPoolErr
}

// ───────────────────────── mensajes de estado ─────────────────────────

// status edita un mensaje de progreso tolerante a errores y flood-waits.
type status struct {
	e         *Engine
	peer      tg.InputPeerClass
	triggerID int
	id        int // id del mensaje de estado (0 = aún no enviado)

	mu       sync.Mutex
	lastText string
	flood    time.Time // no editar hasta esta hora (FLOOD_WAIT)
}

func newStatus(e *Engine, peer tg.InputPeerClass, triggerID int) *status {
	return &status{e: e, peer: peer, triggerID: triggerID}
}

func (s *status) edit(ctx context.Context, text string) {
	s.mu.Lock()
	if time.Now().Before(s.flood) || (s.id != 0 && text == s.lastText) {
		s.mu.Unlock()
		return
	}
	id := s.id
	s.mu.Unlock()

	if id == 0 {
		nid, err := s.e.sendStatusMessage(ctx, s.peer, s.triggerID, text)
		if err != nil {
			fmt.Printf("[status] enviar: %v\n", err)
			return
		}
		s.mu.Lock()
		s.id = nid
		s.lastText = text
		s.mu.Unlock()
		return
	}

	err := s.e.editStatusMessage(ctx, s.peer, id, text)
	if d, ok := tgerr.AsFloodWait(err); ok {
		s.mu.Lock()
		s.flood = time.Now().Add(d)
		s.mu.Unlock()
		return
	}
	if err != nil {
		return // edición fallida: se reintenta en el próximo ciclo
	}
	s.mu.Lock()
	s.lastText = text
	s.mu.Unlock()
}

func (s *status) delete(ctx context.Context) {
	s.mu.Lock()
	id := s.id
	s.mu.Unlock()
	if id == 0 {
		return
	}
	api := s.e.bot.API()
	switch p := s.peer.(type) {
	case *tg.InputPeerChannel:
		_, _ = api.ChannelsDeleteMessages(ctx, &tg.ChannelsDeleteMessagesRequest{
			Channel: &tg.InputChannel{ChannelID: p.ChannelID, AccessHash: p.AccessHash},
			ID:      []int{id},
		})
	default:
		_, _ = api.MessagesDeleteMessages(ctx, &tg.MessagesDeleteMessagesRequest{ID: []int{id}})
	}
}

func (e *Engine) sendStatusMessage(ctx context.Context, peer tg.InputPeerClass, replyTo int, text string) (int, error) {
	res, err := e.bot.API().MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
		Peer:     peer,
		Message:  text,
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: replyTo},
		RandomID: rand.Int63(),
	})
	if err != nil {
		return 0, err
	}
	return messageIDFromUpdates(res), nil
}

func (e *Engine) editStatusMessage(ctx context.Context, peer tg.InputPeerClass, id int, text string) error {
	_, err := e.bot.API().MessagesEditMessage(ctx, &tg.MessagesEditMessageRequest{
		Peer:     peer,
		ID:       id,
		Message:  text,
		NoWebpage: true,
	})
	return err
}

func (e *Engine) sendText(ctx context.Context, peer tg.InputPeerClass, replyTo int, text string) (int, error) {
	return e.sendStatusMessage(ctx, peer, replyTo, text)
}

func messageIDFromUpdates(res tg.UpdatesClass) int {
	switch u := res.(type) {
	case *tg.UpdateShortSentMessage:
		return u.ID
	case *tg.UpdateShort:
		if nm, ok := u.Update.(*tg.UpdateNewMessage); ok {
			return messageID(nm.Message)
		}
	case *tg.Updates:
		for _, up := range u.Updates {
			switch x := up.(type) {
			case *tg.UpdateMessageID:
				return x.ID
			case *tg.UpdateNewMessage:
				if id := messageID(x.Message); id != 0 {
					return id
				}
			}
		}
	}
	return 0
}

func messageID(m tg.MessageClass) int {
	if mm, ok := m.(*tg.Message); ok {
		return mm.ID
	}
	return 0
}

// ───────────────────────── velocímetro ─────────────────────────

// meter calcula velocidad instantánea con ventana móvil.
type meter struct {
	mu     sync.Mutex
	window time.Duration
	dl     []sample
	ul     []sample
}

type sample struct {
	t time.Time
	v int64
}

func newMeter(window time.Duration) *meter {
	return &meter{window: window}
}

func (m *meter) rate(now time.Time, isDL bool, v int64) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	target := &m.dl
	if !isDL {
		target = &m.ul
	}
	*target = append(*target, sample{t: now, v: v})
	// recorta muestras antiguas
	cutoff := now.Add(-m.window)
	i := 0
	for ; i < len(*target); i++ {
		if (*target)[i].t.After(cutoff) {
			break
		}
	}
	if i > 0 {
		*target = (*target)[i:]
	}
	if len(*target) < 2 {
		return 0
	}
	first := (*target)[0]
	last := (*target)[len(*target)-1]
	dt := last.t.Sub(first.t).Seconds()
	if dt < 0.2 {
		return 0
	}
	return float64(last.v-first.v) / dt
}
