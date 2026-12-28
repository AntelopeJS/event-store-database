import { once } from "node:events";
import { type AddressInfo, connect, createServer, type Socket } from "node:net";
import { GetEventStream } from "@antelopejs/interface-event-store";

import { construct, start, stop } from "../../index";
import { auditStream } from "./audit-stream";
import { AUDIT_ROWS, WORKSPACES } from "./previous-rows";
import { testDatabase } from "./test-database";

const [WORKSPACE] = WORKSPACES;

function isBound(address: AddressInfo | string | null): address is AddressInfo {
  return address !== null && typeof address === "object";
}

/** Forwards connections to a server until they are cut. */
async function openRelay(target: URL) {
  const sockets = new Set<Socket>();
  let isCut = false;
  const server = createServer((client) => {
    if (isCut) {
      client.destroy();
      return;
    }
    const upstream = connect(Number(target.port), target.hostname);
    for (const socket of [client, upstream]) {
      sockets.add(socket);
      socket.on("error", () => undefined);
    }
    client.pipe(upstream).pipe(client);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const url = new URL(target);
  const address = server.address();
  url.hostname = "127.0.0.1";
  url.port = isBound(address) ? String(address.port) : "";
  return {
    url: url.toString(),
    cut() {
      isCut = true;
      for (const socket of sockets) socket.destroy();
    },
    repair() {
      isCut = false;
    },
    close: () => server.close(),
  };
}

/** The events counted after a start without a connection, once it is back. */
async function countAfterOutage(url: string): Promise<number> {
  const database = await testDatabase();
  const relay = await openRelay(new URL(url));
  await database.connect(relay.url);
  relay.cut();
  const events = GetEventStream(
    auditStream("audit_outage", "outage"),
    WORKSPACE,
  );
  construct();
  await start();

  relay.repair();
  await events.append(AUDIT_ROWS);
  const counted = await events.count();
  stop();
  await database.disconnect();
  relay.close();
  return counted;
}

const { EVENT_STORE_TEST_URL: given = "" } = process.env;
void countAfterOutage(given).then((counted) => process.send?.(counted));
