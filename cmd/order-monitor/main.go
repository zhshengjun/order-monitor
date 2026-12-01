package main

import (
	"flag"
	"log"

	"order-monitor/internal/app"
)

func main() {
	resetToken := flag.Bool("reset-admin-token", false, "reset login to ADMIN_TOKEN and invalidate all sessions")
	flag.Parse()
	dropPrivileges()
	if err := app.Run(*resetToken); err != nil {
		log.Fatal(err)
	}
	if *resetToken {
		log.Print("登录 Token 已重置")
	}
}
