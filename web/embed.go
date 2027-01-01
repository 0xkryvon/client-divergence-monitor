package web

import (
	"embed"
	"fmt"
	"io/fs"
	"net/http"
)

//go:embed dist/*
var files embed.FS

func Handler() (http.Handler, error) {
	dist, err := fs.Sub(files, "dist")
	if err != nil {
		return nil, fmt.Errorf("load dashboard assets: %w", err)
	}
	return http.FileServer(http.FS(dist)), nil
}
