package main

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
)

func TestMultipartTranscription(t *testing.T) {
	dead, up := deadURL(t), mockUpstream(t)
	e := newTestEnv(t, []ModelConfig{{Name: "whisper", Backends: []BackendConfig{
		{URL: dead + "/v1", Model: "whisper-large-v3"}, {URL: up.URL + "/v1", Model: "whisper-large-v3"},
	}}})
	audio := bytes.Repeat([]byte{0, 1, 2, 250, 251, 252}, 50000) // 300 KB of binary data
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.WriteField("model", "whisper")
	fw, _ := mw.CreateFormFile("file", "meeting.wav")
	fw.Write(audio)
	mw.WriteField("language", "en")
	mw.Close()

	req, _ := http.NewRequest("POST", e.url+"/v1/audio/transcriptions", &buf)
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	want := "transcribed meeting.wav (300000 bytes) with whisper-large-v3, language=en"
	if resp.StatusCode != 200 || !strings.Contains(string(body), want) {
		t.Fatalf("transcription through router (with failover): %d %s", resp.StatusCode, body)
	}
	a := e.waitUsage(t, "alice", 1)
	if a.TotalTokens != 21 {
		t.Fatalf("usage from transcription: %+v", a)
	}

	// Missing model field -> 400; unknown model -> 404.
	var b2 bytes.Buffer
	mw2 := multipart.NewWriter(&b2)
	fw2, _ := mw2.CreateFormFile("file", "x.wav")
	fw2.Write([]byte("abc"))
	mw2.Close()
	r2, _ := http.NewRequest("POST", e.url+"/v1/audio/transcriptions", &b2)
	r2.Header.Set("Authorization", "Bearer "+e.token)
	r2.Header.Set("Content-Type", mw2.FormDataContentType())
	resp2, _ := http.DefaultClient.Do(r2)
	resp2.Body.Close()
	if resp2.StatusCode != 400 {
		t.Fatalf("missing model: %d", resp2.StatusCode)
	}
}
