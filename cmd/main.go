package main

import "github.com/talx-hub/goph-kafker/internal/app"

func main() {
	_, err := app.NewApp()
	if err != nil {
		panic(err)
	}
}
