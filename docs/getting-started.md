# Getting started

## 1. Build from source

You need Go 1.27.5 or newer (`go.mod`; an older 1.27 downloads the newer toolchain, or fails offline). There are no other dependencies.

```sh
go build -o llmodelrouter .
./llmodelrouter version        # prints the version
```

To build for another machine, for example a Jetson or a Raspberry Pi, cross-compile a static binary:

```sh
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o llmodelrouter-arm64 .
```

For Docker on Linux use [Compose setup](operations.md#docker-compose). For a prebuilt
candidate see [distribution](distribution.md). To try it without a GPU, follow the
[local mock quick start](../README.md#quick-start).

## 2. Create a config

Replace `gpu1`, the port, model and capacity below with your own server settings.

```sh
./llmodelrouter init -backend http://gpu1:8000/v1 -model qwen -max-concurrent 8 -key me
```

| Flag | Meaning |
|---|---|
| `-backend URL` | The server's OpenAI base URL, including `/v1` |
| `-model NAME` | The name clients send as `model` |
| `-upstream NAME` | The model name the server expects, when it differs from `-model` |
| `-max-concurrent N` | How many requests the server really runs at once (vLLM `--max-num-seqs`, llama.cpp `--parallel`). Default 4 |
| `-max-output-tokens N` | The longest answer a request may ask for. Default 8192 |
| `-key NAME` | Also create a first API key, printed once |
| `-profile lan\|internet` | `lan` (default): the dashboard and API on your network. `internet`: behind the TLS proxy on the same host, with `trusted_proxies`, a 30 s queue limit and short error details ([production.md](production.md)) |

Plain `./llmodelrouter init` writes a config with no models, to fill in from the web interface (step 4).

Either way it writes `config.json`, readable only by you, with a freshly generated admin key and time limits.
Save the admin key: it's your password for the web interface and the admin API.

The LAN default `:4000` listens on all interfaces. Set `listen` to `127.0.0.1:4000`
for local use. Protect traffic with TLS when crossing a network.

## 3. Run it

Choose one command according to your configuration path.

```sh
./llmodelrouter serve                 # uses ./config.json
./llmodelrouter serve -config /etc/llmodelrouter/config.json
LLMODELROUTER_CONFIG=/path/config.json ./llmodelrouter serve
```

Open `http://localhost:4000/` and sign in with the admin key.

## 4. Add a model

In the web interface, go to **Models → Add model**:

1. **Model name**: what clients will send as `model`, for example `qwen`.
2. **Backend URL**: the OpenAI base URL of your server, including `/v1`, for example
   `http://192.0.2.10:8000/v1` for vLLM or `http://localhost:11434/v1` for Ollama.
3. Click **Test & detect**. The router calls the backend's `/v1/models`, shows how long it took, and lists the
   models the backend serves. Click one to use it as the **upstream model**.
4. **Save.** The model is live immediately; there's no restart.

You can also edit `config.json` directly; the router reloads it within 2 seconds. See
[configuration.md](configuration.md).

**Serving many models behind one server?** A name ending in `/*` is a prefix route. For example, `ollama/*`
pointing at Ollama makes `ollama/llama3.2:3b` and the rest available, and they appear automatically in
`/v1/models`.

## 5. Create a key

Go to **Keys → Create key** and give it a name (a person or an app). The key is shown **once**, together with
ready-to-paste setup for Python, curl, environment variables, Open WebUI and OpenCode.

From the command line instead:

```sh
./llmodelrouter key add alice
./llmodelrouter key add ocr-pipeline -models qwen -rpm 120 -daily-tokens 2000000
```

A running router picks up new keys within 2 seconds.

## 6. Connect clients

Check the [compatibility notes](api.md#compatibility) for your client and backend.
With the Python `openai` package installed, use a dedicated Bash session for this local example.
Paste a client key when prompted. Leave the shell open to run the Python snippet.

```bash
export OPENAI_BASE_URL=http://127.0.0.1:4000/v1
read -r -s -p "Client key: " OPENAI_API_KEY
export OPENAI_API_KEY
```

```python
from openai import OpenAI
client = OpenAI()
print(client.chat.completions.create(model="qwen", messages=[{"role": "user", "content": "Hi"}]).choices[0].message.content)
```

Run `unset OPENAI_API_KEY OPENAI_BASE_URL` afterwards.

| Client | Where to set it |
|---|---|
| Open WebUI | Admin Panel → Settings → Connections → OpenAI API → add URL + key. Set `ENABLE_FORWARD_USER_INFO_HEADERS=true` on Open WebUI so the router can tell its users apart behind the one key (Usage → **By person**) |
| OpenCode | `opencode.json` provider with `@ai-sdk/openai-compatible`, `baseURL` and `apiKey` (Settings shows a snippet) |
| Cline, Continue, Kilo | Choose the "OpenAI compatible" provider, then set the URL and key |
| Whisper clients | Same URL; `POST /v1/audio/transcriptions` works with multipart uploads |

## 7. Try it in the Playground

Open the **Playground** page and pick a model. It streams replies, shows the reasoning of reasoning models, and shows
time to first token, tokens per second, token counts, and which backend answered.

## No GPU? Use the mock backend

```sh
./llmodelrouter mock -listen 127.0.0.1:9000           # imitates vLLM, including /metrics
./llmodelrouter mock -listen 127.0.0.1:9001 -engine llamacpp    # imitates llama.cpp metrics
./llmodelrouter mock -listen 127.0.0.1:9002 -engine none -models llama3.2:3b,phi4-mini   # like Ollama
```

The mock echoes your last message back as the reply and reports word counts as tokens. Model names containing
`think` also stream reasoning. See [development.md](development.md#mock-backend).

## Next steps

- [Routing](routing.md) explains failover, priority tiers, spill-over and fallbacks.
- [Keys and limits](keys-and-limits.md) covers quotas, rate limits and request logging.
- [Operations](operations.md) covers running it as a service, backups and upgrades.
