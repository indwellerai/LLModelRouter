package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/textproto"
	"slices"
	"strings"
)

// Multipart passthrough for /v1/audio/transcriptions, /v1/audio/translations
// and image edits: the form is parsed only to read (and per backend rewrite)
// the "model" field; every other part, files included, is forwarded byte for byte.

type formPart struct {
	header textproto.MIMEHeader
	name   string
	data   []byte
}

type multipartForm struct{ parts []formPart }

// maxFormParts bounds a form's parts: each one costs a header map and a
// buffer on top of its bytes, so many tiny parts would hold far more memory
// than the body budget counts.
const maxFormParts = 256

// Header bounds: a part's header lines become a map of strings (many times
// their bytes), which the body budget doesn't count. Real forms have two or
// three per part.
const (
	maxPartHeaders    = 32       // header values per part
	maxFormHeaderSize = 64 << 10 // header bytes in the whole form
)

func parseMultipartForm(body []byte, boundary string) (*multipartForm, error) {
	if boundary == "" {
		return nil, errors.New("multipart body has no boundary")
	}
	mr := multipart.NewReader(bytes.NewReader(body), boundary)
	f := &multipartForm{}
	headerBytes := 0
	for {
		p, err := mr.NextRawPart()
		if err == io.EOF {
			return f, nil
		}
		if errors.Is(err, multipart.ErrMessageTooLarge) {
			// The 33rd header line (multipartmaxheaders, main.go), or a
			// header block over the parser's own size limit.
			return nil, fmt.Errorf("a part has more than %d header lines", maxPartHeaders)
		}
		if err != nil {
			return nil, err
		}
		if len(f.parts) >= maxFormParts {
			return nil, fmt.Errorf("more than %d parts", maxFormParts)
		}
		// Checked as soon as a part's header is read, before anything more:
		// one oversized part is the most that's ever held.
		n := 0
		for k, vs := range p.Header {
			n += len(vs)
			for _, v := range vs {
				headerBytes += len(k) + len(v) + 4
			}
		}
		if n > maxPartHeaders {
			return nil, fmt.Errorf("a part has more than %d header lines", maxPartHeaders)
		}
		if headerBytes > maxFormHeaderSize {
			return nil, fmt.Errorf("the form's part headers are over %d KB", maxFormHeaderSize>>10)
		}
		data, err := io.ReadAll(p)
		if err != nil {
			return nil, err
		}
		f.parts = append(f.parts, formPart{header: p.Header, name: p.FormName(), data: data})
	}
}

// value is the field's text, trimmed: for the control fields the router
// reads (model, stream, n). A copy: the trimmed text of a part padded with
// megabytes of spaces would otherwise keep the whole part alive wherever
// it's kept (a usage record holds the model name for days).
func (f *multipartForm) value(name string) string {
	v, _ := f.field(name)
	return strings.Clone(strings.TrimSpace(v))
}

// maxControlPart bounds a control field's part (model, stream, n): a few
// bytes in any real form.
const maxControlPart = 4096

// controlTooLarge names a control field whose part is over maxControlPart.
func (f *multipartForm) controlTooLarge() string {
	for _, p := range f.parts {
		if p.name != "prompt" && slices.Contains(formControls, p.name) && textPart(p.header) && len(p.data) > maxControlPart {
			return p.name
		}
	}
	return ""
}

// field returns the first text (non-file) field called name, exactly as it
// is forwarded, and how many there are.
func (f *multipartForm) field(name string) (v string, n int) {
	for _, p := range f.parts {
		if p.name == name && textPart(p.header) {
			if n == 0 {
				v = string(p.data)
			}
			n++
		}
	}
	return v, n
}

// files counts the form's file parts (an image edit's images and mask).
func (f *multipartForm) files() int {
	n := 0
	for _, p := range f.parts {
		if !textPart(p.header) {
			n++
		}
	}
	return n
}

// textPart reports a form field that is text, not a file: a form-data
// disposition without a filename parameter.
func textPart(h textproto.MIMEHeader) bool {
	disp, params, err := mime.ParseMediaType(h.Get("Content-Disposition"))
	if err != nil || disp != "form-data" {
		return false
	}
	_, file := params["filename"]
	return !file
}

// formControls are the fields the router reads and acts on (route, stream,
// generation count, prompt limits, the answer's format, which it checks the
// answer against), and scalar fields a backend acts on that way too: one
// each, or the router and the backend could act on different ones (a
// backend reading the last response_format answers in a format the router,
// reading the first, takes for a broken backend). A list field sent as
// repeated parts (timestamp_granularities[]) is a different name, and stays
// repeatable.
var formControls = []string{"model", "stream", "n", "prompt", "response_format", "stream_format", "timestamp_granularities"}

// duplicateControl names a control field the form repeats ("" if none).
func (f *multipartForm) duplicateControl() string {
	for _, k := range formControls {
		if _, n := f.field(k); n > 1 {
			return k
		}
	}
	return ""
}

// countWriter counts what is written to it, keeping nothing.
type countWriter struct{ n int }

func (c *countWriter) Write(p []byte) (int, error) { c.n += len(p); return len(p), nil }

// size is the length of build(upstream), found by writing the form to a
// counter: what an attempt reserves before it builds the form (boundaries are
// always the same length).
func (f *multipartForm) size(upstream string) int {
	var c countWriter
	f.writeTo(&c, upstream)
	return c.n
}

// build re-encodes the form with the model field set to upstream, into a
// buffer of exactly its size (the reservation size() made).
func (f *multipartForm) build(upstream string) ([]byte, string, error) {
	buf := &sliceWriter{make([]byte, 0, f.size(upstream))}
	ctype, err := f.writeTo(buf, upstream)
	if err != nil {
		return nil, "", err
	}
	return buf.b, ctype, nil
}

// sliceWriter appends to b (sized up front, so it never grows).
type sliceWriter struct{ b []byte }

func (s *sliceWriter) Write(p []byte) (int, error) { s.b = append(s.b, p...); return len(p), nil }

func (f *multipartForm) writeTo(out io.Writer, upstream string) (string, error) {
	w := multipart.NewWriter(out)
	for _, p := range f.parts {
		data := p.data
		if p.name == "model" {
			data = []byte(upstream)
		}
		pw, err := w.CreatePart(p.header)
		if err != nil {
			return "", err
		}
		if _, err := pw.Write(data); err != nil {
			return "", err
		}
	}
	if err := w.Close(); err != nil {
		return "", err
	}
	return w.FormDataContentType(), nil
}
