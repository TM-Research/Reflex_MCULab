import { useEffect, useState } from "react";

// Output levels are not contact feedback. Never substitute command state here.
export function useLevels(enabled) {
  const [levels, set] = useState({});
  useEffect(() => {
    if (!enabled) return;
    let socket,
      closed = false,
      retry,
      watchdog;
    function connect() {
      socket = new WebSocket("ws://" + location.hostname + ":8001/levels");
      const expire = () => {
        set({});
        socket.close();
      };
      watchdog = setTimeout(expire, 3000);
      socket.onmessage = ({ data }) => {
        clearTimeout(watchdog);
        set(JSON.parse(data));
        watchdog = setTimeout(expire, 2000);
      };
      socket.onclose = () => {
        clearTimeout(watchdog);
        set({});
        if (!closed) retry = setTimeout(connect, 4000);
      };
    }
    connect();
    return () => {
      closed = true;
      clearTimeout(watchdog);
      clearTimeout(retry);
      socket?.close();
    };
  }, [enabled]);
  return enabled ? levels : {};
}
