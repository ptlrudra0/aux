# Aux

One speaker, everyone's queue.

Aux is a listening room for a group in one place. The **host device** opens a room and is the
only place sound comes out. Everyone else joins with a 4-character code or a link and gets the
controls: play, pause, next, previous, seek, volume, add to the queue, remove from it.

Built as a plain static site. No accounts, no build step, no paid APIs.

## How it works

- **Audio:** the host tab runs a YouTube IFrame player (the public YouTube IFrame Player API).
  Guests never load a player and never receive audio. Their page only sends commands.
- **Room channel:** commands and room state travel over MQTT over WebSocket through a free
  public broker (EMQX, with HiveMQ and Mosquitto as fallbacks). The host publishes the room
  state as a retained message, so a guest who joins later sees the current song and queue
  immediately.
- **Search:** song search uses public Invidious mirrors. If they are all down, pasting a
  YouTube link still works.

## Use

1. Open the site on the device that has the speaker, tap **Start a room**.
2. Tap **Invite** to copy the link, or read the 4-character code out.
3. Guests open the link (or enter the code) and control the room.

Keep the host tab open and in the foreground: that tab is the speaker. If the screen locks or
the tab is closed, the music stops.

## What this is not

- It does not control the Spotify or YouTube Music apps. Those apps do not expose a remote
  control API that a web page can use without each listener installing an extension.
- It plays through the YouTube player, not through a native audio engine, so background and
  lock-screen playback are not available.

## Run locally

Any static server works:

```
python3 -m http.server 8080
```

Then open `http://localhost:8080`.

## Licence

MIT.
