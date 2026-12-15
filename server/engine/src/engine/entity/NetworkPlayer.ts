import * as rsbuf from '#/network/rsbuf/index.js';

import InvType from '#/cache/config/InvType.js';
import { CoordGrid } from '#/engine/CoordGrid.js';
import { ModalState } from '#/engine/entity/ModalState.js';
import Player from '#/engine/entity/Player.js';
import World from '#/engine/World.js';
import { WorldStat } from '#/engine/WorldStat.js';
import Zone from '#/engine/zone/Zone.js';
import Packet from '#/io/Packet.js';
import ClientGameProtCategory from '#/network/game/client/ClientGameProtCategory.js';
import ServerGameMessageEncoder from '#/network/game/server/ServerGameMessageEncoder.js';
import CamLookAt from '#/network/game/server/model/CamLookAt.js';
import CamMoveTo from '#/network/game/server/model/CamMoveTo.js';
import IfClose from '#/network/game/server/model/IfClose.js';
import IfOpenChat from '#/network/game/server/model/IfOpenChat.js';
import IfOpenMain from '#/network/game/server/model/IfOpenMain.js';
import IfOpenMainSide from '#/network/game/server/model/IfOpenMainSide.js';
import IfOpenOverlay from '#/network/game/server/model/IfOpenOverlay.js';
import IfOpenSide from '#/network/game/server/model/IfOpenSide.js';
import Logout from '#/network/game/server/model/Logout.js';
import NpcInfo from '#/network/game/server/model/NpcInfo.js';
import PlayerInfo from '#/network/game/server/model/PlayerInfo.js';
import RebuildNormal from '#/network/game/server/model/RebuildNormal.js';
import SetMultiway from '#/network/game/server/model/SetMultiway.js';
import UpdateInvFull from '#/network/game/server/model/UpdateInvFull.js';
import UpdateInvPartial from '#/network/game/server/model/UpdateInvPartial.js';
import UpdateRunEnergy from '#/network/game/server/model/UpdateRunEnergy.js';
import UpdateRunWeight from '#/network/game/server/model/UpdateRunWeight.js';
import UpdateStat from '#/network/game/server/model/UpdateStat.js';
import ServerGameMessage from '#/network/game/server/ServerGameMessage.js';
import ClientSocket from '#/server/ClientSocket.js';
import NullClientSocket from '#/server/NullClientSocket.js';
import { printError } from '#/util/Logger.js';
import ClientGameProt from '#/network/game/client/ClientGameProt.js';
import ClientGameProtRepository from '#/network/game/client/ClientGameProtRepository.js';
import ServerGameProtRepository from '#/network/game/server/ServerGameProtRepository.js';

export class NetworkPlayer extends Player {
    client: ClientSocket;
    userLimit = 0; // user packet limit
    clientLimit = 0; // client packet limit
    restrictedLimit = 0;

    userPath: number[] = [];
    opcalled: boolean = false;

    // rs-speedrun (BROWSER_VIEW_ONLY): clients that watch this player. Their input is
    // thrown away and `client` keeps playing. Each gets every packet `client` gets,
    // except player info, npc info and zone updates, which are encoded per socket from
    // what that socket has been told, so a viewer attaching or leaving never changes
    // what `client` sees.
    viewers: Viewer[] = [];
    // while set, write() goes to this socket only
    private writeOnly: ClientSocket | null = null;

    constructor(username: string, username37: bigint, hash64: bigint, client: ClientSocket) {
        super(username, username37, hash64);

        this.client = client;
        this.session = client.uuid;
        this.client.player = this;
    }

    decodeIn() {
        this.userPath = [];
        this.opcalled = false;

        if (this.viewers.length > 0) {
            this.viewers = this.viewers.filter(viewer => viewer.socket.state === 1);
            for (const viewer of this.viewers) {
                viewer.socket.in.pos = 0; // a viewer never acts
            }
        }

        if (!isClientConnected(this)) {
            return false;
        }

        this.lastConnected = World.currentTick;
        this.userLimit = 0;
        this.clientLimit = 0;
        this.restrictedLimit = 0;

        const bytesStart = this.client.in.pos;
        while (this.userLimit < ClientGameProtCategory.USER_EVENT.limit && this.clientLimit < ClientGameProtCategory.CLIENT_EVENT.limit && this.restrictedLimit < ClientGameProtCategory.RESTRICTED_EVENT.limit && this.read()) {
            // empty
        }
        const bytesRead = bytesStart - this.client.in.pos;

        if (bytesRead > 0) {
            this.lastResponse = World.currentTick;
            World.cycleStats[WorldStat.BANDWIDTH_IN] += bytesRead;
        }

        return true;
    }

    static inBuf = Packet.alloc(1);

    read(): boolean {
        if (this.client.available < 1) {
            return false;
        }

        if (this.client.opcode === -1) {
            NetworkPlayer.inBuf.pos = 0;
            this.client.read(NetworkPlayer.inBuf.data, 0, 1);

            if (this.client.decryptor) {
                this.client.opcode = (NetworkPlayer.inBuf.g1() - this.client.decryptor.nextInt()) & 0xff;
            } else {
                this.client.opcode = NetworkPlayer.inBuf.g1();
            }

            const packetType = ClientGameProt.byId[this.client.opcode];
            if (!packetType) {
                this.client.opcode = -1;
                this.client.close();
                return false;
            }

            this.client.waiting = packetType.length;
        }

        if (this.client.waiting === -1) {
            NetworkPlayer.inBuf.pos = 0;
            this.client.read(NetworkPlayer.inBuf.data, 0, 1);

            this.client.waiting = NetworkPlayer.inBuf.g1();
        } else if (this.client.waiting === -2) {
            NetworkPlayer.inBuf.pos = 0;
            this.client.read(NetworkPlayer.inBuf.data, 0, 2);

            this.client.waiting = NetworkPlayer.inBuf.g2();
            if (this.client.waiting > 1600) {
                this.client.close();
                return false;
            }
        }

        if (this.client.available < this.client.waiting) {
            return false;
        }

        NetworkPlayer.inBuf.pos = 0;
        this.client.read(NetworkPlayer.inBuf.data, 0, this.client.waiting);

        const packetType = ClientGameProt.byId[this.client.opcode];
        if (packetType) {
            const decoder = ClientGameProtRepository.getDecoder(packetType);

            if (decoder) {
                const message = decoder.decode(NetworkPlayer.inBuf, this.client.waiting);
                const success: boolean = ClientGameProtRepository.getHandler(packetType)?.handle(message, this) ?? false;

                // todo: move out of model
                if (success && message.category === ClientGameProtCategory.USER_EVENT) {
                    this.userLimit++;
                    this.lastActiveTick = World.currentTick;
                } else if (message.category === ClientGameProtCategory.RESTRICTED_EVENT) {
                    this.restrictedLimit++;
                } else {
                    this.clientLimit++;
                }
            }
        }

        this.client.opcode = -1;
        return true;
    }

    encodeOut() {
        if (!isClientConnected(this)) {
            return;
        }

        if (this.modalMain !== this.lastModalMain || this.modalChat !== this.lastModalChat || this.modalSide !== this.lastModalSide || this.refreshModalClose) {
            if (this.refreshModalClose) {
                this.write(new IfClose());
            }
            this.refreshModalClose = false;

            this.lastModalMain = this.modalMain;
            this.lastModalChat = this.modalChat;
            this.lastModalSide = this.modalSide;
        }

        if (this.refreshModal) {
            if ((this.modalState & ModalState.MAIN) !== ModalState.NONE && (this.modalState & ModalState.SIDE) !== ModalState.NONE) {
                this.write(new IfOpenMainSide(this.modalMain, this.modalSide));
            } else if ((this.modalState & ModalState.MAIN) !== ModalState.NONE) {
                this.write(new IfOpenMain(this.modalMain));
            } else if ((this.modalState & ModalState.CHAT) !== ModalState.NONE) {
                this.write(new IfOpenChat(this.modalChat));
            } else if ((this.modalState & ModalState.SIDE) !== ModalState.NONE) {
                this.write(new IfOpenSide(this.modalSide));
            }

            this.refreshModal = false;
        }

        if (this.overlay !== this.lastOverlay) {
            this.write(new IfOpenOverlay(this.overlay));
            this.lastOverlay = this.overlay;
        }
    }

    writeInner(message: ServerGameMessage): void {
        if (this.writeOnly) {
            this.writeTo(this.writeOnly, message);
            return;
        }

        this.writeTo(this.client, message);
        for (let i = 0; i < this.viewers.length; i++) {
            if (this.viewers[i].socket.state === 1) {
                this.writeTo(this.viewers[i].socket, message);
            }
        }
    }

    private liveViewers(): Viewer[] {
        return this.viewers.filter(viewer => viewer.socket.state === 1);
    }

    // write() calls made by fn go to this socket only
    private writeOnlyTo(socket: ClientSocket, fn: () => void): void {
        const previous = this.writeOnly;
        this.writeOnly = socket;
        try {
            fn();
        } finally {
            this.writeOnly = previous;
        }
    }

    // each socket has its own ISAAC cipher, so every packet is encoded per socket
    private writeTo(client: ClientSocket, message: ServerGameMessage): void {
        const encoder: ServerGameMessageEncoder<ServerGameMessage> | undefined = ServerGameProtRepository.getEncoder(message);
        if (!encoder) {
            printError(`No encoder for ${message.constructor.name}`);
            return;
        }

        const prot = encoder.prot;
        const buf = client.out;

        buf.pos = 0;

        if (client.encryptor) {
            buf.p1(prot.id + client.encryptor.nextInt());
        } else {
            buf.p1(prot.id);
        }

        if (prot.length === -1) {
            buf.pos += 1;
        } else if (prot.length === -2) {
            buf.pos += 2;
        }

        const start: number = buf.pos;
        encoder.encode(buf, message);

        if (prot.length === -1) {
            buf.psize1(buf.pos - start);
        } else if (prot.length === -2) {
            buf.psize2(buf.pos - start);
        }

        client.send(buf.data.subarray(0, buf.pos));
        World.cycleStats[WorldStat.BANDWIDTH_OUT] += buf.pos;
    }

    override logout() {
        console.warn(`[LOGOUT DEBUG] NetworkPlayer.logout() sending LOGOUT packet for ${this.username}`);
        // the playing client only: a takeover logs out the old client, viewers stay
        this.writeTo(this.client, new Logout());
    }

    // rs-speedrun: attach a browser that watches this player while `client` keeps
    // playing. Nothing about the game changes: no modal is closed, no script or
    // timer runs, no packet from the viewer is ever read.
    attachViewer(socket: ClientSocket): void {
        socket.player = this;
        socket.state = 1;
        socket.send(Uint8Array.from([2, Math.min(this.staffModLevel, 2), 1]));

        const viewer: Viewer = { socket, view: new rsbuf.ViewBuild(), loadedZones: new Set(), lastBuild: this.buildArea.lastBuild };
        this.viewers.push(viewer);

        this.writeOnlyTo(socket, () => {
            // the map the playing client has loaded. Player and npc info start from
            // scratch for this socket (viewer.view), and updateZones() sends it every
            // zone in full on its first pass.
            this.write(new RebuildNormal(CoordGrid.zone(this.originX), CoordGrid.zone(this.originZ), this.buildArea.mapsquares));
            this.writeClientState();
            if ((this.modalState & ModalState.MAIN) !== ModalState.NONE && (this.modalState & ModalState.SIDE) !== ModalState.NONE) {
                this.write(new IfOpenMainSide(this.modalMain, this.modalSide));
            } else if ((this.modalState & ModalState.MAIN) !== ModalState.NONE) {
                this.write(new IfOpenMain(this.modalMain));
            } else if ((this.modalState & ModalState.CHAT) !== ModalState.NONE) {
                this.write(new IfOpenChat(this.modalChat));
            } else if ((this.modalState & ModalState.SIDE) !== ModalState.NONE) {
                this.write(new IfOpenSide(this.modalSide));
            }
            if (this.overlay !== -1) {
                this.write(new IfOpenOverlay(this.overlay));
            }
            this.writeInvsFull();
            this.write(new UpdateRunWeight(Math.trunc(this.runweight / 1000)));
        });
    }

    // every inventory the client has, in full. Listeners still waiting for their
    // first send are left to updateInvs(), which sends them to every socket.
    private writeInvsFull(): void {
        for (const listener of this.invListeners) {
            if (!listener || listener.firstSeen) {
                continue;
            }
            const inv = listener.source === -1 ? World.getInventory(listener.type) : World.getPlayerByUid(listener.source)?.getInventory(listener.type);
            if (inv) {
                this.write(new UpdateInvFull(listener.com, inv));
            }
        }
    }

    closeViewers(): void {
        for (const viewer of this.viewers) {
            if (viewer.socket.state === 1) {
                this.writeTo(viewer.socket, new Logout());
                viewer.socket.close();
            }
        }
        this.viewers = [];
    }

    override terminate() {
        this.client.terminate();
    }

    updateMap() {
        // update the camera after rebuild.
        for (const info of this.cameraPackets.all()) {
            const localX = info.camX - CoordGrid.zoneOrigin(this.originX);
            const localZ = info.camZ - CoordGrid.zoneOrigin(this.originZ);
            if (info.type === 0) {
                this.write(new CamMoveTo(localX, localZ, info.height, info.rotationSpeed, info.rotationMultiplier));
            } else if (info.type === 1) {
                this.write(new CamLookAt(localX, localZ, info.height, info.rotationSpeed, info.rotationMultiplier));
            }
            info.unlink();
        }

        // map zone changed
        const mapZone = CoordGrid.packCoord(0, (this.x >> 6) << 6, (this.z >> 6) << 6);
        if (this.lastMapZone !== mapZone) {
            // map zone triggers
            if (this.lastMapZone !== -1) {
                const { x, z } = CoordGrid.unpackCoord(this.lastMapZone);
                this.triggerMapzoneExit(x, z);
            }

            this.triggerMapzone((this.x >> 6) << 6, (this.z >> 6) << 6);
            this.lastMapZone = mapZone;
        }

        // zone changed
        const zone = CoordGrid.packCoord(this.level, (this.x >> 3) << 3, (this.z >> 3) << 3);
        if (this.lastZone !== zone) {
            this.buildArea.rebuildZones();

            // zone triggers
            const lastWasMulti = World.gameMap.isMulti(this.lastZone);
            const nowIsMulti = World.gameMap.isMulti(zone);
            if (lastWasMulti != nowIsMulti) {
                this.write(new SetMultiway(nowIsMulti));
            }

            if (this.lastZone !== -1) {
                const { level, x, z } = CoordGrid.unpackCoord(this.lastZone);
                this.triggerZoneExit(level, x, z);
            }

            this.triggerZone(this.level, (this.x >> 3) << 3, (this.z >> 3) << 3);
            this.lastZone = zone;
        }
    }

    updatePlayers() {
        const dx = Math.abs(this.lastTickX - this.x);
        const dz = Math.abs(this.lastTickZ - this.z);
        const rebuild = this.lastLevel !== this.level;
        if (this.viewers.length === 0) {
            this.write(new PlayerInfo(rsbuf.playerInfo(this.client.out.pos, this.slot, dx, dz, rebuild)));
            return;
        }
        this.writeTo(this.client, new PlayerInfo(rsbuf.playerInfo(this.client.out.pos, this.slot, dx, dz, rebuild)));
        for (const viewer of this.liveViewers()) {
            this.writeTo(viewer.socket, new PlayerInfo(rsbuf.playerInfo(viewer.socket.out.pos, this.slot, dx, dz, rebuild, viewer.view)));
        }
    }

    updateNpcs() {
        const dx = Math.abs(this.lastTickX - this.x);
        const dz = Math.abs(this.lastTickZ - this.z);
        const rebuild = this.lastLevel !== this.level;
        if (this.viewers.length === 0) {
            this.write(new NpcInfo(rsbuf.npcInfo(this.client.out.pos, this.slot, dx, dz, rebuild)));
            return;
        }
        this.writeTo(this.client, new NpcInfo(rsbuf.npcInfo(this.client.out.pos, this.slot, dx, dz, rebuild)));
        for (const viewer of this.liveViewers()) {
            this.writeTo(viewer.socket, new NpcInfo(rsbuf.npcInfo(viewer.socket.out.pos, this.slot, dx, dz, rebuild, viewer.view)));
        }
    }

    updateZones() {
        if (this.viewers.length === 0) {
            this.updateClientZones();
            return;
        }
        this.writeOnlyTo(this.client, () => this.updateClientZones());
        for (const viewer of this.liveViewers()) {
            this.writeOnlyTo(viewer.socket, () => this.updateViewerZones(viewer));
        }
    }

    // a viewer's zones, tracked like the playing client's but without the fast paths
    private updateViewerZones(viewer: Viewer) {
        if (viewer.lastBuild !== this.buildArea.lastBuild) {
            // the map was rebuilt, which clears the client's zones
            viewer.loadedZones.clear();
            viewer.lastBuild = this.buildArea.lastBuild;
        }
        const activeZones: Set<number> = this.buildArea.activeZones;
        for (const zoneIndex of viewer.loadedZones) {
            if (!activeZones.has(zoneIndex)) {
                viewer.loadedZones.delete(zoneIndex);
            }
        }
        for (const zoneIndex of activeZones) {
            const zone: Zone = World.gameMap.getZoneIndex(zoneIndex);
            if (!viewer.loadedZones.has(zoneIndex)) {
                zone.writeFullFollows(this);
                viewer.loadedZones.add(zoneIndex);
            }
            zone.writePartialEncloses(this);
            zone.writePartialFollows(this);
        }
    }

    private updateClientZones() {
        const loadedZones: Set<number> = this.buildArea.loadedZones;
        const activeZones: Set<number> = this.buildArea.activeZones;

        // With stable membership, all active zones are loaded. Visit the smaller
        // change set directly; most players have no zone updates on a given tick.
        // Fall back to the active-zone scan when the global change set is larger.
        if (!this.buildArea.zonesChanged && loadedZones.size === activeZones.size && World.zonesTracking.size < activeZones.size) {
            for (const zone of World.zonesTracking) {
                if (!activeZones.has(zone.index)) continue;
                zone.writePartialEncloses(this);
                zone.writePartialFollows(this);
            }
            return;
        }

        // Membership only changes on a rebuild; busy ticks need not rescan it.
        if (this.buildArea.zonesChanged || loadedZones.size !== activeZones.size) {
            for (const zoneIndex of loadedZones) {
                if (!activeZones.has(zoneIndex)) {
                    loadedZones.delete(zoneIndex);
                }
            }
        }

        // update active zones
        for (const zoneIndex of activeZones) {
            const zone: Zone = World.gameMap.getZoneIndex(zoneIndex);
            // Loaded zones only need processing when the engine tracked a change.
            if (loadedZones.has(zoneIndex) && !World.zonesTracking.has(zone)) continue;
            if (!loadedZones.has(zone.index)) {
                zone.writeFullFollows(this);
            }
            zone.writePartialEncloses(this);
            zone.writePartialFollows(this);
            loadedZones.add(zone.index);
        }
        this.buildArea.zonesChanged = false;
    }

    updateStats() {
        for (let i = 0; i < this.stats.length; i++) {
            if (this.stats[i] !== this.lastStats[i] || this.levels[i] !== this.lastLevels[i]) {
                this.write(new UpdateStat(i, this.stats[i], this.levels[i]));
                this.lastStats[i] = this.stats[i];
                this.lastLevels[i] = this.levels[i];
            }
        }

        if (Math.floor(this.runenergy) / 100 !== Math.floor(this.lastRunEnergy) / 100) {
            this.write(new UpdateRunEnergy(this.runenergy));
            this.lastRunEnergy = this.runenergy;
        }
    }

    updateInvs() {
        let runWeightChanged = false;
        let firstSeen = false;

        for (let i = 0; i < this.invListeners.length; i++) {
            const listener = this.invListeners[i];
            if (!listener) {
                continue;
            }

            const needsFullUpdate = listener.firstSeen;

            if (listener.source === -1) {
                // world inventory
                const inv = World.getInventory(listener.type);
                if (!inv) {
                    continue;
                }

                if (needsFullUpdate) {
                    this.write(new UpdateInvFull(listener.com, inv));
                    listener.firstSeen = false;
                } else if (inv.update) {
                    this.write(new UpdateInvPartial(listener.com, inv, ...inv.getDirtySlots()));
                }
            } else {
                // player inventory
                const player = World.getPlayerByUid(listener.source);
                if (!player) {
                    continue;
                }

                const inv = player.getInventory(listener.type);
                if (!inv) {
                    continue;
                }

                if (needsFullUpdate) {
                    this.write(new UpdateInvFull(listener.com, inv));
                    firstSeen = true; // ensure weight is sent between logins
                    listener.firstSeen = false;
                } else if (inv.update) {
                    this.write(new UpdateInvPartial(listener.com, inv, ...inv.getDirtySlots()));
                }

                if (inv.update || needsFullUpdate) {
                    const invType = InvType.get(listener.type);
                    if (invType.runweight) {
                        runWeightChanged = true;
                    }
                }
            }
        }

        if (runWeightChanged) {
            const current = this.runweight;
            this.calculateRunWeight();
            runWeightChanged = current !== this.runweight;
        }

        if (runWeightChanged || firstSeen) {
            this.write(new UpdateRunWeight(Math.trunc(this.runweight / 1000)));
        }
    }
}

// rs-speedrun: a view-only client and what it has been told (see NetworkPlayer.viewers)
type Viewer = {
    socket: ClientSocket;
    view: rsbuf.ViewBuild;
    loadedZones: Set<number>;
    // buildArea.lastBuild when loadedZones was last cleared
    lastBuild: number;
};

export function isClientConnected(player: Player): player is NetworkPlayer {
    return player instanceof NetworkPlayer && !(player.client instanceof NullClientSocket);
}
