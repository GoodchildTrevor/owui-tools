# owui-tools

Functions for [Open WebUI](https://github.com/open-webui/open-webui) that connect a chat to self-hosted services: image generation, document search and audio transcription.

| File | Type | What it does |
|---|---|---|
| [`image_gen.py`](image_gen.py) | Filter | Generates an image when the user asks for one in the chat |
| [`rag_agent`](rag_agent) | Filter | Adds documents found by a search agent to the prompt |
| [`transcriber.py`](transcriber.py) | Pipe | Transcribes audio and video files attached to a message |

The status lines and messages that the functions show to the user are in Russian.

---

## Installation

1. In Open WebUI, open **Admin Panel → Functions**.
2. Create a function and paste the contents of one file.
3. Enable the function. A filter must also be switched on for the models that use it, or globally. The pipe appears in the model list as **WhisperX Transcription**.
4. Set the valves of the function where it has them.

The files need `requests`, `aiohttp` and `pydantic`, which Open WebUI already has.

---

## image_gen.py

A filter that reacts to the last user message.

1. It looks for a Russian request to draw something, such as «нарисуй» or «создай картинку».
2. It asks an Ollama model to turn the request into a short prompt for FLUX.
3. It sends the prompt to the image server and shows the picture in the chat.

Messages without such a request pass through unchanged.

**Setup.** The file has three placeholders. Replace them before you add the function:

| Placeholder | Value |
|---|---|
| `YOUR_IMAGE_SERVER` | URL of the image endpoint that returns a PNG, for example `POST /generate` of [text2image](https://github.com/GoodchildTrevor/text2image) |
| `YOUR_OLLAMA_SERVER` | URL of the Ollama `/api/generate` endpoint |
| `MODEL_HERE` | Name of the Ollama model that writes the prompt |

---

## rag_agent

A filter that answers from your documents. The backend is [searcher-agent](https://github.com/GoodchildTrevor/searcher-agent).

1. It sends the question and the chat history to the agent's `/agent-query` endpoint.
2. It shows the found documents in the chat as links to a preview service, such as [file-viewer](https://github.com/GoodchildTrevor/file-viewer).
3. It puts the found text into the prompt, so the model answers from the documents.

The file has no `.py` extension. Paste its contents as they are.

**Valves:**

| Valve | Default | Meaning |
|---|---|---|
| `AGENT_API_URL` | placeholder | Full URL of the `/agent-query` endpoint |
| `PREVIEW_BASE_PATH` | placeholder | Base URL for the file preview links |
| `SEARCH_TOOL` | `vector_search_docs` | Search tool the agent uses; also part of the preview paths |
| `COLLECTION` | `docs` | Qdrant collection |
| `MAX_ITERATIONS` | `3` | Largest number of reasoning steps of the agent |
| `EXPANSION_COUNT` | `3` | Number of query rewrites the agent generates |
| `CONFIDENCE_THRESHOLD` | `0.5` | Lowest confidence at which an answer is accepted |
| `SHOULD_ANSWER` | `false` | Let the agent write the final answer itself |
| `RAW_SEARCH` | `true` | Also search with the user's own wording |

---

## transcriber.py

A pipe that works as a model in the chat. The backend is [transcriber](https://github.com/GoodchildTrevor/transcriber).

1. It takes the files attached to the message from the Open WebUI uploads folder.
2. For each file it asks whether the recording has several speakers and, if so, how many.
3. It sends the file to the transcriber service and returns the text, with speakers marked when that was requested.

A file that was already processed in the chat is not sent again.

The service address is the constant `WHISPER_API_URL` at the top of the file. Its default is `http://transcriber:8005/transcriber`, which fits a container named `transcriber` in the same Docker network.

**Valves:**

| Valve | Default | Meaning |
|---|---|---|
| `LANGUAGE` | `auto` | Language code, or `auto` to detect the language |
| `TIMEOUT` | `180` | Longest wait for one file, in seconds |
| `UPLOADS_BASE_PATH` | `/app/backend/data/uploads` | Folder where Open WebUI stores uploaded files |

---

## License

[MIT](LICENSE)
