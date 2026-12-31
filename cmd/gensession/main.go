// Command gensession convierte una sesión string de Telethon, GramJS,
// Pyrogram o gogram al formato de sesión string de gotd ("gotd1:…").
//
// Uso:
//
//	gensession <sesión string>       # imprime la sesión gotd equivalente
//	gensession                       # lee la sesión de stdin
package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/tgsession"
)

func main() {
	s := ""
	if len(os.Args) > 1 {
		s = os.Args[1]
	} else {
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			s += sc.Text()
		}
	}
	s = strings.TrimSpace(s)
	if s == "" {
		fmt.Fprintln(os.Stderr, "uso: gensession <sesión string> (o stdin)")
		os.Exit(1)
	}

	out, d, err := tgsession.Convert(s)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	fmt.Println("── sesión decodificada ──")
	fmt.Printf("DC: %d · Addr: %s\n", d.DC, d.Addr)
	fmt.Printf("AuthKey: %d bytes\n", len(d.AuthKey))
	if d.UserID != 0 {
		fmt.Printf("UserID: %d\n", d.UserID)
	}
	fmt.Println("── sesión string de gotd ──")
	fmt.Println(out)
}
