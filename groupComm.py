"""Comunicação em grupo: multicast confiável + política de entrega.

Camadas de um processo (de baixo para cima):

    reliableUDP.ReliableChannel   ACK, retransmissão, descarte de duplicatas
    GroupChannel (este módulo)    handshake, fim da rodada, ordem de entrega
    aplicação (bank.py)           recebe as mensagens já ordenadas

``GroupChannel`` não sabe o que as mensagens significam: recebe um ``body``
(objeto JSON) da aplicação, faz multicast e chama ``deliver(src, seq, body)``
quando a ``DeliveryPolicy`` libera a mensagem. A política é a única parte que
decide a ordem: ``FifoDelivery`` (Parte 1b/2, apenas FIFO por remetente) ou
``TotalOrderDelivery`` (Parte 3, ordem total com relógios lógicos de Lamport,
Cap. 5).
"""

import heapq
import logging
import threading

import reliableUDP
from reliableUDP import DATA, ORDER_ACK, READY, STOP

log = logging.getLogger(__name__)

# Intervalo com que a thread de recepção verifica se deve parar.
_POLL = 0.1


class DeliveryPolicy:
    """Decide quando uma mensagem recebida pode ser entregue à aplicação.

    Políticas passivas (como ``FifoDelivery``) só implementam ``on_receive``;
    políticas ativas (como ``TotalOrderDelivery``) também sobrescrevem
    ``on_send`` (para carimbar pacotes ``DATA`` antes do envio) e ``on_packet``
    (para processar e emitir pacotes de controle como ``ORDER_ACK``).
    """

    name = "custom"

    def on_send(self, src, seq):
        """Campos extras a anexar ao pacote DATA antes do envio, ou None."""
        return None

    def on_receive(self, src, seq, body):
        raise NotImplementedError

    def on_packet(self, packet):
        """Processa um pacote DATA ou de controle vindo do canal confiável.

        Devolve ``(ready, outgoing)``:
        - ``ready``: lista de ``(src, seq, body)`` na ordem de entrega;
        - ``outgoing``: lista de ``(packet_type, seq, body, extra)`` a enviar
          por multicast pelo ``GroupChannel``.
        """
        if packet["t"] == DATA:
            return self.on_receive(packet["src"], packet["seq"],
                                   packet.get("body")), []
        return [], []

    def delivered_count(self, src):
        """Quantas mensagens de ``src`` já foram entregues."""
        raise NotImplementedError


class FifoDelivery(DeliveryPolicy):
    """Ordem FIFO com fila de espera (hold-back queue) por remetente.

    Uma mensagem só é entregue depois de todas as anteriores do mesmo
    remetente. Quem chega adiantado espera na fila; ao entregar a esperada,
    liberam-se as seguintes que já estavam na fila. Como os números começam
    em 0, o próximo número esperado de um remetente é a quantidade de
    mensagens já entregues dele.

    Remetentes diferentes são independentes: FIFO não define como intercalar
    mensagens de agências diferentes, e é isso que permite a divergência.
    """

    name = "fifo"

    def __init__(self):
        self._held = {}       # remetente -> {seq: body} esperando na fila
        self._delivered = {}  # remetente -> quantidade entregue
        self.held_count = 0   # mensagens que chegaram adiantadas e esperaram

    def on_receive(self, src, seq, body):
        held = self._held.setdefault(src, {})
        held[seq] = body
        expected = self._delivered.get(src, 0)
        if seq != expected:
            self.held_count += 1
            log.debug("message %s from %s held (waiting for %s)",
                      seq, src, expected)
        ready = []
        while expected in held:
            ready.append((src, expected, held.pop(expected)))
            expected += 1
        self._delivered[src] = expected
        return ready

    def delivered_count(self, src):
        return self._delivered.get(src, 0)


class TotalOrderDelivery(DeliveryPolicy):
    """Multicast totalmente ordenado com relógios lógicos de Lamport (Cap. 5).

    Mantém:
    - um relógio lógico ``clock`` (inicializado em 0);
    - uma fila FIFO unificada por remetente (indexada por ``fseq``) para
      pacotes ``DATA`` e ``ORDER_ACK``, satisfazendo a premissa de canais FIFO
      do algoritmo de Lamport mesmo sobre o ``ReliableChannel`` (que entrega
      pacotes retransmitidos fora de ordem);
    - uma fila de prioridade (hold-back queue) ordenada por ``(ts, src, seq)``;
    - o conjunto de membros que já confirmaram (``ORDER_ACK``) cada ``DATA``.

    Uma mensagem no topo da fila de prioridade só é entregue quando foi
    confirmada por **todos** os membros do grupo. Como o ``ORDER_ACK`` de cada
    membro carrega ``ts > ts_msg`` e chega pela fila FIFO unificada daquele
    membro, nenhum outro membro pode ter em trânsito uma mensagem anterior com
    carimbo menor. Assim, todas as réplicas entregam exatamente a mesma
    sequência global de operações.
    """

    name = "total"

    def __init__(self, my_id, member_ids):
        self.my_id = my_id
        self.member_ids = frozenset(member_ids)
        self.clock = 0
        self._next_fseq = 0
        self._next_ack_seq = 0
        self._fifo_held = {}       # src -> {fseq: packet}
        self._fifo_expected = {}   # src -> próximo fseq esperado
        self._queue = []           # min-heap de (ts, src, seq, body)
        self._acks = {}            # (orig_src, orig_seq) -> set(ack_src)
        self._delivered = {}       # orig_src -> quantidade entregue
        self.held_count = 0        # DATA enfileiradas na hold-back queue
        self.fifo_held_count = 0   # pacotes retidos por reordenação FIFO
        self.max_queue_size = 0    # pico da fila de prioridade

    def on_send(self, src, seq):
        """Incrementa o relógio lógico e carimba o DATA com ``(ts, fseq)``."""
        self.clock += 1
        fseq = self._next_fseq
        self._next_fseq += 1
        return {"ts": self.clock, "fseq": fseq}

    def on_packet(self, packet):
        kind = packet["t"]
        if kind not in (DATA, ORDER_ACK):
            return [], []
        if "ts" not in packet or "fseq" not in packet:
            log.warning("Ignoring %s from %s without Lamport fields (mixed "
                        "delivery_order?)", kind, packet.get("src"))
            return [], []

        src = packet["src"]
        fseq = packet["fseq"]
        held = self._fifo_held.setdefault(src, {})
        held[fseq] = packet
        expected = self._fifo_expected.get(src, 0)
        if fseq != expected:
            self.fifo_held_count += 1
            log.debug("%s fseq=%d from %s held in FIFO buffer (waiting for %d)",
                      kind, fseq, src, expected)
            return [], []

        outgoing = []
        while expected in held:
            next_packet = held.pop(expected)
            expected += 1
            self._process_in_order(next_packet, outgoing)
        self._fifo_expected[src] = expected

        ready = self._drain_ready()
        return ready, outgoing

    def _process_in_order(self, packet, outgoing):
        kind = packet["t"]
        src = packet["src"]
        ts = packet["ts"]
        # Regra de Lamport na recepção: L_i <- max(L_i, ts) + 1.
        self.clock = max(self.clock, ts) + 1

        if kind == DATA:
            seq = packet["seq"]
            body = packet.get("body")
            heapq.heappush(self._queue, (ts, src, seq, body))
            if len(self._queue) > self.max_queue_size:
                self.max_queue_size = len(self._queue)
            self.held_count += 1
            log.debug("queued DATA (%s,%s) ts=%d (clock=%d, queue=%d)",
                      src, seq, ts, self.clock, len(self._queue))

            # Multicast de ORDER_ACK para todo o grupo com L_i <- L_i + 1.
            self.clock += 1
            ack_seq = self._next_ack_seq
            self._next_ack_seq += 1
            fseq = self._next_fseq
            self._next_fseq += 1
            outgoing.append((
                ORDER_ACK,
                ack_seq,
                None,
                {
                    "ts": self.clock,
                    "fseq": fseq,
                    "orig_src": src,
                    "orig_seq": seq,
                },
            ))
        elif kind == ORDER_ACK:
            key = (packet["orig_src"], packet["orig_seq"])
            self._acks.setdefault(key, set()).add(src)
            log.debug("ORDER_ACK from %s for (%s,%s) ts=%d (acks=%d/%d)",
                      src, key[0], key[1], ts,
                      len(self._acks[key]), len(self.member_ids))

    def _drain_ready(self):
        ready = []
        while self._queue:
            ts, src, seq, body = self._queue[0]
            key = (src, seq)
            acks = self._acks.get(key)
            if acks is None or not (self.member_ids <= acks):
                break
            heapq.heappop(self._queue)
            self._acks.pop(key, None)
            self._delivered[src] = self._delivered.get(src, 0) + 1
            log.debug("delivering (%s,%s) ts=%d in total order (remaining=%d)",
                      src, seq, ts, len(self._queue))
            ready.append((src, seq, body))
        return ready

    def delivered_count(self, src):
        return self._delivered.get(src, 0)


def make_policy(order, my_id, member_ids):
    """Cria a política de entrega configurada ('total' ou 'fifo')."""
    normalized = order.strip().lower()
    if normalized == "total":
        return TotalOrderDelivery(my_id, member_ids)
    if normalized == "fifo":
        return FifoDelivery()
    raise ValueError(
        f"Unknown delivery order {order!r} (expected 'total' or 'fifo')"
    )


class GroupChannel:
    """Grupo de processos de uma rodada, sobre um socket UDP já vinculado.

    - ``announce()`` envia o READY; ``handshake_complete`` indica que todos
      os membros estão prontos para receber.
    - ``multicast(body)`` envia uma mensagem a todos, inclusive a si; o
      processo também só aplica a própria mensagem quando ela é entregue.
    - ``finish()`` envia o STOP com a quantidade de mensagens enviadas.
      ``delivery_complete`` indica que todos enviaram STOP e todas as
      mensagens anunciadas foram entregues.

    ``deliver`` é chamado sempre pela thread de recepção, uma mensagem por
    vez, então a aplicação não precisa de lock para aplicar as entregas.
    """

    def __init__(self, sock, my_id, experiment_id, members, deliver, *,
                 policy=None, loss_rate=0.0, retransmit_timeout=0.1,
                 max_retries=30, delay_ms=0.0, jitter_ms=0.0):
        self.sock = sock
        self.my_id = my_id
        self.experiment_id = experiment_id
        self.member_ids = [m["id"] for m in members]
        self.deliver = deliver
        self.policy = policy if policy is not None else FifoDelivery()
        self.channel = reliableUDP.ReliableChannel(
            sock, my_id, experiment_id, members,
            loss_rate=loss_rate,
            retransmit_timeout=retransmit_timeout,
            max_retries=max_retries,
            delay_ms=delay_ms,
            jitter_ms=jitter_ms,
        )
        self.handshake_complete = threading.Event()
        self.delivery_complete = threading.Event()
        self._stop_receiving = threading.Event()
        self._send_lock = threading.Lock()
        self._next_seq = 0
        self._finished = False
        self._handshakes = set()
        self._announced = {}  # remetente -> quantidade de DATA (do STOP)
        self._thread = threading.Thread(
            target=self._receive_loop,
            name=f"group-receiver-{my_id}",
            daemon=True,
        )

    # --- ciclo de vida -----------------------------------------------------

    def start(self):
        self.channel.start()
        self._thread.start()

    def close(self):
        """Para a recepção e as retransmissões. Não fecha o socket."""
        self._stop_receiving.set()
        if self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2)
        self.channel.close()

    def stats(self):
        return self.channel.stats()

    @property
    def held_count(self):
        return getattr(self.policy, "held_count", 0)

    # --- envio -------------------------------------------------------------

    def announce(self):
        self.channel.multicast(READY, 0)

    @property
    def sent_count(self):
        with self._send_lock:
            return self._next_seq

    def multicast(self, body, before_send=None):
        """Envia ``body`` ao grupo e devolve o número de sequência usado.

        ``before_send(seq)``, se informado, roda antes do envio e sob o
        mesmo lock: serve para a aplicação registrar a espera pela própria
        entrega sem corrida com a thread de recepção.
        """
        with self._send_lock:
            if self._finished:
                raise RuntimeError("the round is finishing")
            seq = self._next_seq
            self._next_seq += 1
            extra = self.policy.on_send(self.my_id, seq)
            if before_send is not None:
                before_send(seq)
            self.channel.multicast(DATA, seq, body, extra=extra)
            return seq

    def finish(self):
        """Anuncia o fim dos envios. Depois disso ``multicast`` falha."""
        with self._send_lock:
            if self._finished:
                return
            self._finished = True
            # O STOP leva a quantidade de mensagens enviadas: quem recebe
            # sabe quantas esperar, mesmo que o STOP chegue antes de alguma
            # retransmissão.
            self.channel.multicast(STOP, self._next_seq)

    def wait_until_acked(self, timeout):
        return self.channel.wait_until_acked(timeout)

    # --- recepção ----------------------------------------------------------

    def _receive_loop(self):
        while not self._stop_receiving.is_set():
            try:
                raw, addr = self.sock.recvfrom(65535)
            except (TimeoutError, ConnectionError):
                # ConnectionError: no Windows, um ICMP "porta inacessível" de
                # um envio anterior aparece no recvfrom; basta ignorar.
                continue
            except OSError:
                return  # socket fechado pelo fim ou abort da rodada

            packet = reliableUDP.decode(raw)
            if packet is None or packet["exp"] != self.experiment_id:
                continue  # datagrama inválido ou de outra rodada
            packet = self.channel.receive(packet, addr)
            if packet is not None:
                self._handle(packet)

    def _handle(self, packet):
        kind, src, seq = packet["t"], packet["src"], packet["seq"]
        if kind == READY:
            self._handshakes.add(src)
            log.debug("handshake received from %s", src)
            if (len(self._handshakes) >= len(self.member_ids)
                    and not self.handshake_complete.is_set()):
                log.info("Received all %d handshakes.", len(self.member_ids))
                self.handshake_complete.set()
        elif kind in (DATA, ORDER_ACK):
            with self._send_lock:
                ready, outgoing = self.policy.on_packet(packet)
                for out_type, out_seq, out_body, out_extra in outgoing:
                    self.channel.multicast(out_type, out_seq, out_body,
                                           extra=out_extra)
            for message in ready:
                self.deliver(*message)
        elif kind == STOP:
            self._announced[src] = seq
        self._check_complete()

    def _check_complete(self):
        if self.delivery_complete.is_set():
            return
        if len(self._announced) < len(self.member_ids):
            return
        with self._send_lock:
            done = all(self.policy.delivered_count(src) >= count
                       for src, count in self._announced.items())
        if done:
            log.info("All messages delivered.")
            self.delivery_complete.set()
