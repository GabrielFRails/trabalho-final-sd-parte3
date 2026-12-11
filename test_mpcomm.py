"""Testes automáticos.  Rodar com:  python3 -m unittest -v

- transporte (Parte 1b): canal confiável, perda, duplicatas;
- grupo (Partes 1b e 3): ordenação FIFO, ordem total de Lamport (Cap. 5),
  fim da rodada, atraso emulado;
- aplicação (Parte 2): banco, gerador de carga, métricas do coordenador e
  argumentos do bankClient.

Usam sockets UDP reais na interface de loopback, sem gRPC nem outros
processos, e terminam em poucos segundos.
"""

import argparse
import itertools
import pickle
import random
import threading
import time
import unittest
from socket import AF_INET, SOCK_DGRAM, socket

import bankClient
import reliableUDP
import rpcClient
from bank import Bank, InvalidCommand, validate
from coordinator import (
    count_inversions,
    divergent_accounts,
    fifo_violations,
    order_difference,
)
from groupComm import FifoDelivery, GroupChannel, TotalOrderDelivery, make_policy
from reliableUDP import DATA, ORDER_ACK, READY, STOP, ReliableChannel
from workload import Workload


class Endpoint:
    """Um socket UDP com um ReliableChannel e uma thread que recebe."""

    def __init__(self, my_id, peers, loss_rate=0.0, max_retries=30, seed=0,
                 delay_ms=0.0, jitter_ms=0.0):
        self.sock = socket(AF_INET, SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.05)
        self.peers = peers
        self.loss_rate = loss_rate
        self.max_retries = max_retries
        self.my_id = my_id
        self.seed = seed
        self.delay_ms = delay_ms
        self.jitter_ms = jitter_ms
        self.delivered = []
        self.arrival_times = []
        self._stop = threading.Event()

    @property
    def address(self):
        host, port = self.sock.getsockname()
        return {"host": host, "udp_port": port}

    def start(self):
        self.channel = ReliableChannel(
            self.sock, self.my_id, 1, self.peers,
            loss_rate=self.loss_rate, retransmit_timeout=0.02,
            max_retries=self.max_retries,
            delay_ms=self.delay_ms, jitter_ms=self.jitter_ms,
        )
        self.channel._random.seed(self.seed)  # perdas reproduzíveis
        self.channel.start()
        self._thread = threading.Thread(target=self._receive, daemon=True)
        self._thread.start()

    def _receive(self):
        while not self._stop.is_set():
            try:
                raw, addr = self.sock.recvfrom(65535)
            except TimeoutError:
                continue
            except OSError:
                return
            packet = reliableUDP.decode(raw)
            if packet is not None:
                packet = self.channel.receive(packet, addr)
                if packet is not None:
                    self.delivered.append((packet["src"], packet["seq"]))
                    self.arrival_times.append(time.monotonic())

    def close(self):
        self._stop.set()
        self._thread.join()
        self.channel.close()
        self.sock.close()


def run_transfer(n_messages, loss_rate, max_retries=30):
    """Envia n_messages DATA de A para B e devolve (A, B)."""
    receiver = Endpoint(1, [], loss_rate, max_retries, seed=1)
    sender = Endpoint(0, [receiver.address], loss_rate, max_retries, seed=2)
    receiver.start()
    sender.start()
    for seq in range(n_messages):
        sender.channel.multicast(DATA, seq)
    sender.channel.wait_until_acked(timeout=20)
    sender.close()
    receiver.close()
    return sender, receiver


class DecodeTest(unittest.TestCase):
    def test_rejects_invalid_datagrams(self):
        invalid = [
            b"lixo",
            b"\xff\xfe",
            b"{}",
            pickle.dumps(("READY", 1)),  # formato antigo
            b'{"t":"DATA","exp":1,"src":"x","seq":0,"dst":0}',  # src não é int
            b'{"t":"ACK","exp":1,"src":0,"seq":0,"dst":0}',  # ACK sem ack_t
            b'{"t":"OUTRO","exp":1,"src":0,"seq":0,"dst":0}',
            b'{"t":"DATA","exp":1,"src":0,"seq":0,"dst":0,"body":[1]}',
            b'{"t":"READY","exp":1,"src":0,"seq":0,"dst":0,"body":{}}',
            b'{"t":"DATA","exp":1,"src":0,"seq":0,"dst":0,"ts":true}',
            b'{"t":"DATA","exp":1,"src":0,"seq":0,"dst":0,"ts":-1}',
            b'{"t":"DATA","exp":1,"src":0,"seq":0,"dst":0,"orig_src":0}',
            b'{"t":"READY","exp":1,"src":0,"seq":0,"dst":0,"ts":1}',
            b'{"t":"ORDER_ACK","exp":1,"src":0,"seq":0,"dst":0,"ts":1,"fseq":0,"orig_src":0}',
            b'{"t":"ORDER_ACK","exp":1,"src":0,"seq":0,"dst":0,"ts":1,"fseq":0,"orig_src":0,"orig_seq":0,"body":{}}',
        ]
        for raw in invalid:
            with self.subTest(raw=raw):
                self.assertIsNone(reliableUDP.decode(raw))

    def test_round_trip(self):
        packet = {"t": DATA, "exp": 1, "src": 0, "seq": 3, "dst": 2}
        self.assertEqual(reliableUDP.decode(reliableUDP.encode(packet)), packet)

    def test_round_trip_with_body(self):
        packet = {"t": DATA, "exp": 1, "src": 0, "seq": 3, "dst": 2,
                  "body": {"op": "DEPOSIT", "account": 1, "amount": 500}}
        self.assertEqual(reliableUDP.decode(reliableUDP.encode(packet)), packet)

    def test_round_trip_total_order_packets(self):
        data_pkt = {"t": DATA, "exp": 1, "src": 0, "seq": 3, "dst": 2,
                    "ts": 5, "fseq": 7,
                    "body": {"op": "INTEREST", "basis_points": 100}}
        ack_pkt = {"t": ORDER_ACK, "exp": 1, "src": 2, "seq": 4, "dst": 0,
                   "ts": 7, "fseq": 9, "orig_src": 0, "orig_seq": 3}
        t_ack = {"t": "ACK", "exp": 1, "src": 0, "seq": 4, "dst": 0,
                 "ack_t": ORDER_ACK}
        for packet in (data_pkt, ack_pkt, t_ack):
            with self.subTest(packet=packet):
                self.assertEqual(reliableUDP.decode(reliableUDP.encode(packet)),
                                 packet)


class ReliableChannelTest(unittest.TestCase):
    def test_no_loss(self):
        sender, receiver = run_transfer(100, loss_rate=0.0)
        stats = sender.channel.stats()
        self.assertEqual(sorted(receiver.delivered), [(0, n) for n in range(100)])
        self.assertEqual(stats.retransmissions, 0)
        self.assertEqual(stats.acks_received, 100)

    def test_loss_is_recovered_exactly_once(self):
        sender, receiver = run_transfer(200, loss_rate=0.3)
        sender_stats = sender.channel.stats()
        receiver_stats = receiver.channel.stats()
        # Todas chegaram, cada uma uma única vez...
        self.assertEqual(sorted(receiver.delivered), [(0, n) for n in range(200)])
        # ...porque houve retransmissões e duplicatas descartadas.
        self.assertGreater(sender_stats.retransmissions, 0)
        self.assertGreater(receiver_stats.duplicates, 0)
        self.assertEqual(sender_stats.gave_up, 0)

    def test_without_retransmission_messages_are_lost(self):
        sender, receiver = run_transfer(200, loss_rate=0.3, max_retries=0)
        self.assertLess(len(receiver.delivered), 200)
        self.assertEqual(sender.channel.stats().retransmissions, 0)

    def test_duplicate_is_acked_but_not_delivered(self):
        receiver = Endpoint(1, [])
        receiver.start()
        packet = {"t": DATA, "exp": 1, "src": 0, "seq": 0, "dst": 0}
        address = ("127.0.0.1", receiver.address["udp_port"])
        self.assertIsNotNone(receiver.channel.receive(dict(packet), address))
        self.assertIsNone(receiver.channel.receive(dict(packet), address))
        stats = receiver.channel.stats()
        receiver.close()
        self.assertEqual(stats.acks_sent, 2)  # o ACK repetido é necessário
        self.assertEqual(stats.duplicates, 1)


class FifoMetricTest(unittest.TestCase):
    def test_fifo_violations(self):
        self.assertEqual(fifo_violations([(0, 0), (1, 0), (0, 1), (1, 1)]), 0)
        self.assertEqual(fifo_violations([(0, 1), (0, 0), (0, 3), (0, 2)]), 2)
        self.assertEqual(fifo_violations([(0, 2), (0, 0), (0, 1)]), 2)


class DelayTest(unittest.TestCase):
    """Atraso emulado (UDP_DELAY_MS / UDP_JITTER_MS)."""

    def test_datagrams_are_delayed_and_reordered(self):
        receiver = Endpoint(1, [])
        sender = Endpoint(0, [receiver.address], delay_ms=50, jitter_ms=50)
        receiver.start()
        sender.start()
        sent_at = time.monotonic()
        for seq in range(50):
            sender.channel.multicast(DATA, seq)
        self.assertTrue(sender.channel.wait_until_acked(timeout=10))
        sender.close()
        receiver.close()
        self.assertEqual(sorted(receiver.delivered), [(0, n) for n in range(50)])
        self.assertGreaterEqual(min(receiver.arrival_times) - sent_at, 0.045)
        # Cada datagrama tem seu próprio atraso: a ordem de chegada muda.
        self.assertGreater(fifo_violations(receiver.delivered), 0)
        # O prazo do ACK acompanha o RTT emulado: nada é reenviado à toa.
        self.assertEqual(sender.channel.stats().retransmissions, 0)


def fifo_feed(policy, arrivals):
    """Passa chegadas (remetente, número) pela política; devolve as entregas."""
    delivered = []
    for src, seq in arrivals:
        delivered += [(s, n) for s, n, _ in policy.on_receive(src, seq, None)]
    return delivered


def new_group(n_members=1, deliver=None):
    """GroupChannel sem socket, para alimentar _handle diretamente."""
    members = [{"id": i, "host": "127.0.0.1", "udp_port": 1}
               for i in range(n_members)]
    delivered = []
    group = GroupChannel(None, 0, 1, members,
                         deliver or (lambda s, n, b: delivered.append((s, n))))
    return group, delivered


def feed(group, packets):
    for kind, src, seq in packets:
        group._handle({"t": kind, "src": src, "seq": seq})


class FifoDeliveryTest(unittest.TestCase):
    """Ordenação FIFO: a fila de espera (FifoDelivery)."""

    def test_out_of_order_arrivals_are_delivered_in_fifo_order(self):
        policy = FifoDelivery()
        delivered = fifo_feed(policy, [(0, seq) for seq in [2, 0, 3, 1, 4]])
        self.assertEqual(delivered, [(0, n) for n in range(5)])
        self.assertEqual(policy.held_count, 2)  # o 2 e o 3 esperaram

    def test_senders_are_independent(self):
        # O 0 do remetente 0 está atrasado, mas isso não segura o remetente 1:
        # FIFO só ordena mensagens de um mesmo remetente.
        delivered = fifo_feed(FifoDelivery(),
                              [(0, 1), (1, 0), (1, 1), (0, 0)])
        self.assertEqual(delivered, [(1, 0), (1, 1), (0, 0), (0, 1)])

    def test_body_is_delivered_with_the_message(self):
        policy = FifoDelivery()
        self.assertEqual(policy.on_receive(0, 1, {"x": 1}), [])
        self.assertEqual(policy.on_receive(0, 0, {"x": 0}),
                         [(0, 0, {"x": 0}), (0, 1, {"x": 1})])

    def test_round_ends_only_after_the_gap_is_filled(self):
        group, delivered = new_group()
        feed(group, [(READY, 0, 0), (DATA, 0, 1), (DATA, 0, 2), (STOP, 0, 3)])
        self.assertTrue(group.handshake_complete.is_set())
        self.assertEqual(delivered, [])  # tudo esperando pelo 0
        self.assertFalse(group.delivery_complete.is_set())
        feed(group, [(DATA, 0, 0)])  # chega a retransmissão
        self.assertEqual(delivered, [(0, 0), (0, 1), (0, 2)])
        self.assertTrue(group.delivery_complete.is_set())

    def test_round_waits_for_every_member_stop(self):
        group, _ = new_group(n_members=2)
        feed(group, [(DATA, 0, 0), (STOP, 0, 1)])
        self.assertFalse(group.delivery_complete.is_set())
        feed(group, [(STOP, 1, 0)])  # o membro 1 não enviou nada
        self.assertTrue(group.delivery_complete.is_set())

    def test_fifo_over_real_lossy_transfer(self):
        # Ordem de chegada real produzida pelo canal com 30% de perda.
        _, receiver = run_transfer(200, loss_rate=0.3)
        arrivals = receiver.delivered
        self.assertGreater(fifo_violations(arrivals), 0)  # chegou fora de ordem
        delivered = fifo_feed(FifoDelivery(), arrivals)
        self.assertEqual(delivered, [(0, n) for n in range(200)])
        self.assertEqual(fifo_violations(delivered), 0)


class GroupChannelTest(unittest.TestCase):
    """Três membros no loopback, com atraso, perda e corpo das mensagens."""

    def test_every_member_delivers_every_message_once_in_fifo_order(self):
        n_members, n_messages = 3, 20
        sockets = []
        for _ in range(n_members):
            sock = socket(AF_INET, SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            sock.settimeout(0.05)
            sockets.append(sock)
        members = [{"id": i, "host": "127.0.0.1",
                    "udp_port": sock.getsockname()[1]}
                   for i, sock in enumerate(sockets)]
        delivered = {i: [] for i in range(n_members)}
        groups = [
            GroupChannel(sock, i, 1, members,
                         lambda s, n, body, i=i: delivered[i].append((s, n, body)),
                         loss_rate=0.1, retransmit_timeout=0.02,
                         delay_ms=5, jitter_ms=20)
            for i, sock in enumerate(sockets)
        ]
        try:
            for group in groups:
                group.channel._random.seed(group.my_id)
                group.start()
            for group in groups:
                group.announce()
            for group in groups:
                self.assertTrue(group.handshake_complete.wait(10))
            for n in range(n_messages):
                for group in groups:
                    seq = group.multicast({"from": group.my_id, "n": n})
                    self.assertEqual(seq, n)
            for group in groups:
                group.finish()
            for group in groups:
                self.assertTrue(group.delivery_complete.wait(15))
                self.assertTrue(group.wait_until_acked(15))
        finally:
            for group, sock in zip(groups, sockets):
                group.close()
                sock.close()

        expected = {(s, n) for s in range(n_members) for n in range(n_messages)}
        for member, entries in delivered.items():
            with self.subTest(member=member):
                ops = [(s, n) for s, n, _ in entries]
                self.assertEqual(len(ops), len(expected))
                self.assertEqual(set(ops), expected)
                self.assertEqual(fifo_violations(ops), 0)
                self.assertTrue(all(body == {"from": s, "n": n}
                                    for s, n, body in entries))

    def test_multicast_after_finish_fails(self):
        group, _ = new_group(n_members=0)  # sem destinatários: nada é enviado
        group.finish()
        with self.assertRaises(RuntimeError):
            group.multicast({"op": "DEPOSIT"})


def _data_pkt(src, seq, ts, fseq, body=None):
    pkt = {"t": DATA, "exp": 1, "src": src, "seq": seq, "dst": 0,
           "ts": ts, "fseq": fseq}
    if body is not None:
        pkt["body"] = body
    return pkt


def _order_ack_pkt(src, seq, ts, fseq, orig_src, orig_seq):
    return {"t": ORDER_ACK, "exp": 1, "src": src, "seq": seq, "dst": 0,
            "ts": ts, "fseq": fseq, "orig_src": orig_src, "orig_seq": orig_seq}


class TotalOrderDeliveryTest(unittest.TestCase):
    """Ordem total com relógios lógicos de Lamport (Cap. 5)."""

    def test_make_policy_validation(self):
        self.assertIsInstance(make_policy("total", 0, [0, 1]), TotalOrderDelivery)
        self.assertIsInstance(make_policy("FIFO", 0, [0, 1]), FifoDelivery)
        with self.assertRaises(ValueError):
            make_policy("causal", 0, [0, 1])

    def test_lamport_clock_rules_on_send_and_receive(self):
        policy = TotalOrderDelivery(my_id=1, member_ids=[0, 1])
        self.assertEqual(policy.on_send(1, 0), {"ts": 1, "fseq": 0})
        self.assertEqual(policy.clock, 1)

        # Recebe DATA com ts=10 -> clock = max(1, 10) + 1 = 11;
        # emite ORDER_ACK com clock = 12 e fseq = 1.
        ready, outgoing = policy.on_packet(_data_pkt(0, 0, ts=10, fseq=0,
                                                     body={"x": 1}))
        self.assertEqual(ready, [])
        self.assertEqual(policy.clock, 12)
        self.assertEqual(len(outgoing), 1)
        out_type, out_seq, out_body, out_extra = outgoing[0]
        self.assertEqual((out_type, out_seq, out_body), (ORDER_ACK, 0, None))
        self.assertEqual(out_extra,
                         {"ts": 12, "fseq": 1, "orig_src": 0, "orig_seq": 0})

    def test_tie_breaking_by_sender_id_and_wait_for_all_acks(self):
        # Duas mensagens concorrentes com mesmo ts=1 (src=0 e src=1) chegam em
        # ordens opostas em duas réplicas; ambas devem entregar (0,0) antes de (1,0).
        p0 = TotalOrderDelivery(my_id=0, member_ids=[0, 1])
        p1 = TotalOrderDelivery(my_id=1, member_ids=[0, 1])

        m0 = _data_pkt(0, 0, ts=1, fseq=0, body={"m": 0})
        m1 = _data_pkt(1, 0, ts=1, fseq=0, body={"m": 1})

        # p0 recebe m0 depois m1; p1 recebe m1 depois m0.
        r0, out0_a = p0.on_packet(m0)
        r0b, out0_b = p0.on_packet(m1)
        self.assertEqual(r0 + r0b, [])

        r1, out1_a = p1.on_packet(m1)
        r1b, out1_b = p1.on_packet(m0)
        self.assertEqual(r1 + r1b, [])

        # Converte outgoing em pacotes recebidos (cada remetente com seus fseqs).
        acks_from_0 = [
            _order_ack_pkt(0, seq, extra["ts"], extra["fseq"] + 1,
                           extra["orig_src"], extra["orig_seq"])
            for _, seq, _, extra in (out0_a + out0_b)
        ]
        acks_from_1 = [
            _order_ack_pkt(1, seq, extra["ts"], extra["fseq"] + 1,
                           extra["orig_src"], extra["orig_seq"])
            for _, seq, _, extra in (out1_a + out1_b)
        ]

        delivered_0, delivered_1 = [], []
        # Entrega os ACKs em ordens diferentes nas duas réplicas.
        for pkt in acks_from_1 + acks_from_0:
            ready, out = p0.on_packet(pkt)
            self.assertEqual(out, [])
            delivered_0.extend(ready)
        for pkt in acks_from_0 + acks_from_1:
            ready, out = p1.on_packet(pkt)
            self.assertEqual(out, [])
            delivered_1.extend(ready)

        expected = [(0, 0, {"m": 0}), (1, 0, {"m": 1})]
        self.assertEqual(delivered_0, expected)
        self.assertEqual(delivered_1, expected)
        self.assertEqual(p0.delivered_count(0), 1)
        self.assertEqual(p0.delivered_count(1), 1)

    def test_order_ack_before_its_own_data_still_delivers(self):
        p2 = TotalOrderDelivery(my_id=2, member_ids=[0, 1, 2])
        # p1 já viu DATA(0,0) e enviou ORDER_ACK (fseq=0 de p1) antes de DATA(0,0) chegar em p2.
        ready, out = p2.on_packet(_order_ack_pkt(1, 0, ts=3, fseq=0,
                                                 orig_src=0, orig_seq=0))
        self.assertEqual((ready, out), ([], []))

        # Agora chega DATA(0,0) (fseq=0 de p0) em p2.
        ready, out = p2.on_packet(_data_pkt(0, 0, ts=1, fseq=0, body={"ok": 1}))
        self.assertEqual(ready, [])
        self.assertEqual(len(out), 1)
        _, ack_seq, _, extra = out[0]

        # Chega ORDER_ACK de p0 (fseq=1 de p0): ainda falta p2.
        ready, _ = p2.on_packet(_order_ack_pkt(0, 0, ts=2, fseq=1,
                                               orig_src=0, orig_seq=0))
        self.assertEqual(ready, [])

        # Chega o próprio ORDER_ACK de p2 -> entrega!
        ready, _ = p2.on_packet(_order_ack_pkt(2, ack_seq, extra["ts"],
                                               extra["fseq"], 0, 0))
        self.assertEqual(ready, [(0, 0, {"ok": 1})])

    def test_fifo_reordering_regression_ack_before_earlier_data(self):
        # Regressão crítica: sem fila FIFO unificada por remetente, um ORDER_ACK
        # de P0 para m1 (ts=2) chegando antes de um DATA anterior m0 (ts=1) de P0
        # causaria entrega prematura de m1 antes de m0 em P2, violando ordem total.
        p2 = TotalOrderDelivery(my_id=2, member_ids=[0, 1, 2])

        # P2 recebe m1=(1,0, ts=2, fseq=0) e gera seu próprio ORDER_ACK para m1.
        ready, out_m1 = p2.on_packet(_data_pkt(1, 0, ts=2, fseq=0, body={"m": 1}))
        self.assertEqual(ready, [])
        _, s2, _, e2 = out_m1[0]

        # P2 recebe ORDER_ACK(m1) de P1 (fseq=1) e de si mesmo (fseq=0).
        ready, _ = p2.on_packet(_order_ack_pkt(1, 0, ts=4, fseq=1,
                                               orig_src=1, orig_seq=0))
        self.assertEqual(ready, [])
        ready, _ = p2.on_packet(_order_ack_pkt(2, s2, e2["ts"], e2["fseq"],
                                               orig_src=1, orig_seq=0))
        self.assertEqual(ready, [])

        # Chega ORDER_ACK(m1) de P0 com fseq=1 ANTES de m0 (fseq=0, ts=1) de P0!
        # Deve ficar retido no buffer FIFO de P0; m1 NÃO pode ser entregue ainda.
        ready, _ = p2.on_packet(_order_ack_pkt(0, 0, ts=3, fseq=1,
                                               orig_src=1, orig_seq=0))
        self.assertEqual(ready, [])
        self.assertEqual(p2.fifo_held_count, 1)

        # Agora chega o DATA atrasado m0=(0,0, ts=1, fseq=0) de P0!
        # Ele entra na frente de m1 na fila de prioridade e gera ORDER_ACK para m0.
        ready, out_m0 = p2.on_packet(_data_pkt(0, 0, ts=1, fseq=0, body={"m": 0}))
        self.assertEqual(ready, [])
        self.assertEqual(len(out_m0), 1)
        _, s2_m0, _, e2_m0 = out_m0[0]

        # Chegam os ORDER_ACKs de m0 de P0 (fseq=2), P1 (fseq=2) e P2.
        ready, _ = p2.on_packet(_order_ack_pkt(0, 1, ts=5, fseq=2,
                                               orig_src=0, orig_seq=0))
        self.assertEqual(ready, [])
        ready, _ = p2.on_packet(_order_ack_pkt(1, 1, ts=6, fseq=2,
                                               orig_src=0, orig_seq=0))
        self.assertEqual(ready, [])
        ready, _ = p2.on_packet(_order_ack_pkt(2, s2_m0, e2_m0["ts"],
                                               e2_m0["fseq"], 0, 0))
        # m0 (ts=1) sai PRIMEIRO e libera m1 (ts=2) logo em seguida!
        self.assertEqual(ready, [(0, 0, {"m": 0}), (1, 0, {"m": 1})])

    def test_delayed_order_ack_releasing_held_data_emits_outgoing_ack(self):
        # fseq=1 (DATA) de P1 chega antes de fseq=0 (ORDER_ACK) de P1.
        p0 = TotalOrderDelivery(my_id=0, member_ids=[0, 1])
        ready, out = p0.on_packet(_data_pkt(1, 0, ts=5, fseq=1, body={"x": 9}))
        self.assertEqual((ready, out), ([], []))
        self.assertEqual(p0.fifo_held_count, 1)

        # Quando fseq=0 (ORDER_ACK) chega, o DATA retido em fseq=1 é processado
        # na mesma chamada e deve emitir o ORDER_ACK correspondente.
        ready, out = p0.on_packet(_order_ack_pkt(1, 0, ts=3, fseq=0,
                                                 orig_src=0, orig_seq=0))
        self.assertEqual(ready, [])
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0][0], ORDER_ACK)
        self.assertEqual(out[0][3]["orig_src"], 1)
        self.assertEqual(out[0][3]["orig_seq"], 0)

    def test_single_member_group(self):
        p0 = TotalOrderDelivery(my_id=0, member_ids=[0])
        meta = p0.on_send(0, 0)
        ready, out = p0.on_packet(_data_pkt(0, 0, meta["ts"], meta["fseq"],
                                            body={"solo": True}))
        self.assertEqual(ready, [])
        self.assertEqual(len(out), 1)
        _, ack_seq, _, extra = out[0]
        ready, out2 = p0.on_packet(_order_ack_pkt(0, ack_seq, extra["ts"],
                                                  extra["fseq"], 0, 0))
        self.assertEqual(out2, [])
        self.assertEqual(ready, [(0, 0, {"solo": True})])


class TotalOrderIntegrationTest(unittest.TestCase):
    """Integração no loopback com sockets reais, atraso, jitter, perda e Bank."""

    def _make_cluster(self, n_members, *, loss_rate, delay_ms, jitter_ms):
        sockets = []
        for _ in range(n_members):
            sock = socket(AF_INET, SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            sock.settimeout(0.05)
            sockets.append(sock)
        members = [{"id": i, "host": "127.0.0.1",
                    "udp_port": sock.getsockname()[1]}
                   for i, sock in enumerate(sockets)]
        member_ids = [m["id"] for m in members]
        banks = {i: Bank(10, 100_000) for i in range(n_members)}
        applied = {i: [] for i in range(n_members)}

        def make_deliver(idx):
            def _deliver(src, seq, body):
                res = banks[idx].apply(body)
                applied[idx].append((src, seq, res.accepted))
            return _deliver

        groups = [
            GroupChannel(
                sock, i, 1, members, make_deliver(i),
                policy=TotalOrderDelivery(i, member_ids),
                loss_rate=loss_rate, retransmit_timeout=0.02,
                delay_ms=delay_ms, jitter_ms=jitter_ms,
            )
            for i, sock in enumerate(sockets)
        ]
        return sockets, groups, banks, applied

    def test_three_replicas_bank_consistent_under_delay_jitter_and_loss(self):
        n_members, n_ops = 3, 25
        sockets, groups, banks, applied = self._make_cluster(
            n_members, loss_rate=0.3, delay_ms=10, jitter_ms=40,
        )
        try:
            for group in groups:
                group.channel._random.seed(100 + group.my_id)
                group.start()
            for group in groups:
                group.announce()
            for group in groups:
                self.assertTrue(group.handshake_complete.wait(10))

            # Cada réplica envia sua carga concorrentemente em sua própria thread.
            def send_workload(group):
                wl = Workload(seed=7, branch_id=group.my_id, n_accounts=10)
                for _ in range(n_ops):
                    group.multicast(wl.next_command())
                group.finish()

            threads = [threading.Thread(target=send_workload, args=(g,))
                       for g in groups]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15)

            for group in groups:
                self.assertTrue(group.delivery_complete.wait(25))
                self.assertTrue(group.wait_until_acked(25))
            stats = [group.stats() for group in groups]
        finally:
            for group, sock in zip(groups, sockets):
                group.close()
                sock.close()

        total_ops = n_members * n_ops
        expected_ids = {(s, n) for s in range(n_members) for n in range(n_ops)}
        ref_order = [(s, n) for s, n, _ in applied[0]]
        ref_outcomes = applied[0]

        for i in range(n_members):
            with self.subTest(branch=i):
                order_i = [(s, n) for s, n, _ in applied[i]]
                self.assertEqual(len(order_i), total_ops)
                self.assertEqual(set(order_i), expected_ids)
                self.assertEqual(fifo_violations(order_i), 0)
                # Ordem global EXATAMENTE idêntica (0 inversões) e mesmas decisões.
                self.assertEqual(order_difference(ref_order, order_i),
                                 (None, 0, total_ops * (total_ops - 1) // 2))
                self.assertEqual(applied[i], ref_outcomes)
                self.assertEqual(banks[i].digest(), banks[0].digest())

        self.assertEqual(
            divergent_accounts({i: banks[i].snapshot() for i in range(n_members)}),
            [],
        )
        # Cada operação gera N pacotes DATA e N² pacotes ORDER_ACK no grupo.
        self.assertEqual(sum(s.data_sent for s in stats), total_ops * n_members)
        self.assertEqual(sum(s.order_acks_sent for s in stats),
                         total_ops * n_members * n_members)
        # A perda de 30% realmente foi exercitada e recuperada sem violar ordem.
        self.assertGreater(sum(s.retransmissions for s in stats), 0)
        self.assertGreater(sum(s.duplicates for s in stats), 0)
        self.assertEqual(sum(s.gave_up for s in stats), 0)

    def test_concurrent_deposit_and_interest_are_consistent(self):
        # Exemplo clássico do livro (Cap. 5): depósito de R$ 100 e juros de 1%
        # enviados simultaneamente sob jitter alto devem convergir para o mesmo saldo.
        sockets, groups, banks, applied = self._make_cluster(
            3, loss_rate=0.0, delay_ms=20, jitter_ms=50,
        )
        try:
            for group in groups:
                group.channel._random.seed(200 + group.my_id)
                group.start()
            for group in groups:
                group.announce()
            for group in groups:
                self.assertTrue(group.handshake_complete.wait(10))

            groups[0].multicast(deposit(3, 10_000))
            groups[2].multicast(interest(100))
            for group in groups:
                group.finish()
            for group in groups:
                self.assertTrue(group.delivery_complete.wait(10))
                self.assertTrue(group.wait_until_acked(10))
        finally:
            for group, sock in zip(groups, sockets):
                group.close()
                sock.close()

        self.assertEqual({banks[i].digest() for i in range(3)},
                         {banks[0].digest()})
        self.assertIn(banks[0].balance(3), (111_000, 111_100))
        self.assertEqual(applied[0], applied[1])
        self.assertEqual(applied[0], applied[2])


def deposit(account, amount):
    return {"op": "DEPOSIT", "account": account, "amount": amount}


def withdraw(account, amount):
    return {"op": "WITHDRAW", "account": account, "amount": amount}


def interest(basis_points):
    return {"op": "INTEREST", "basis_points": basis_points}


class BankTest(unittest.TestCase):
    def test_deposit_and_interest_do_not_commute(self):
        # Exemplo do livro (Cap. 5): R$ 1000 + R$ 100 e juros de 1%.
        first = Bank(1, 100_000)
        first.apply(deposit(0, 10_000))
        first.apply(interest(100))
        second = Bank(1, 100_000)
        second.apply(interest(100))
        second.apply(deposit(0, 10_000))
        self.assertEqual(first.balance(0), 111_100)   # R$ 1111,00
        self.assertEqual(second.balance(0), 111_000)  # R$ 1110,00
        self.assertNotEqual(first.digest(), second.digest())

    def test_withdraw_outcome_depends_on_order(self):
        first = Bank(1, 10_000)
        self.assertTrue(first.apply(deposit(0, 5_000)).accepted)
        self.assertTrue(first.apply(withdraw(0, 12_000)).accepted)
        second = Bank(1, 10_000)
        self.assertFalse(second.apply(withdraw(0, 12_000)).accepted)
        self.assertTrue(second.apply(deposit(0, 5_000)).accepted)
        self.assertEqual((first.balance(0), second.balance(0)), (3_000, 15_000))

    def test_transfer_conserves_money(self):
        bank = Bank(3, 10_000)
        self.assertTrue(bank.apply({"op": "TRANSFER", "account": 0,
                                    "target": 2, "amount": 7_000}).accepted)
        self.assertFalse(bank.apply({"op": "TRANSFER", "account": 0,
                                     "target": 1, "amount": 7_000}).accepted)
        self.assertEqual(bank.snapshot(), [3_000, 10_000, 17_000])
        self.assertEqual(bank.total(), 30_000)

    def test_same_sequence_gives_same_state(self):
        commands = [cmd for _, cmd in zip(range(300),
                                          iter(Workload(5, 0, 10).next_command, None))]
        banks = [Bank(10, 100_000) for _ in range(2)]
        for bank in banks:
            for command in commands:
                bank.apply(command)
        self.assertEqual(banks[0].digest(), banks[1].digest())

    def test_invalid_commands(self):
        invalid = [
            None,
            {"op": "ROB", "account": 0, "amount": 1},
            {"op": "DEPOSIT", "account": 0},
            {"op": "DEPOSIT", "account": 10, "amount": 1},
            {"op": "DEPOSIT", "account": 0, "amount": 0},
            {"op": "DEPOSIT", "account": 0, "amount": 1.5},
            {"op": "DEPOSIT", "account": True, "amount": 1},
            {"op": "TRANSFER", "account": 1, "target": 1, "amount": 1},
            {"op": "INTEREST", "basis_points": 0},
        ]
        bank = Bank(10, 100)
        for command in invalid:
            with self.subTest(command=command):
                with self.assertRaises(InvalidCommand):
                    validate(command, 10)
                # Entregue mesmo assim, é rejeitado sem mudar o estado.
                self.assertFalse(bank.apply(command).accepted)
        self.assertEqual(bank.snapshot(), [100] * 10)

    def test_validate_drops_extra_fields(self):
        self.assertEqual(validate({"op": "INTEREST", "basis_points": 5,
                                   "account": 3}, 10),
                         {"op": "INTEREST", "basis_points": 5})

    def test_proto_conversion(self):
        command = {"op": "TRANSFER", "account": 1, "target": 2, "amount": 300}
        message = rpcClient.command_to_proto(command)
        self.assertEqual(rpcClient.command_from_proto(message), command)


class WorkloadTest(unittest.TestCase):
    def take(self, workload, n):
        return [workload.next_command() for _ in range(n)]

    def test_same_seed_same_commands(self):
        self.assertEqual(self.take(Workload(42, 1, 10), 100),
                         self.take(Workload(42, 1, 10), 100))
        self.assertNotEqual(self.take(Workload(42, 1, 10), 100),
                            self.take(Workload(42, 2, 10), 100))

    def test_generated_commands_are_valid(self):
        for command in self.take(Workload(1, 0, 10), 500):
            self.assertEqual(validate(command, 10), command)
        for command in self.take(Workload(1, 0, 1), 50):
            validate(command, 1)  # com uma conta não há transferência


class OrderMetricsTest(unittest.TestCase):
    def test_count_inversions_matches_brute_force(self):
        rng = random.Random(3)
        for size in (0, 1, 2, 7, 50):
            values = list(range(size))
            rng.shuffle(values)
            brute = sum(1 for i, j in itertools.combinations(range(size), 2)
                        if values[i] > values[j])
            self.assertEqual(count_inversions(values), brute)

    def test_order_difference(self):
        a = [(0, 0), (1, 0), (0, 1), (2, 0)]
        self.assertEqual(order_difference(a, list(a)), (None, 0, 6))
        b = [(0, 0), (0, 1), (1, 0), (2, 0)]
        self.assertEqual(order_difference(a, b), (1, 1, 6))
        self.assertEqual(order_difference(a, a[:3]), (3, 0, 3))

    def test_divergent_accounts(self):
        self.assertEqual(divergent_accounts({0: [1, 2, 3], 1: [1, 5, 3],
                                             2: [1, 2, 4]}), [1, 2])


class BankClientTest(unittest.TestCase):
    """Conversão e validação dos argumentos do bankClient (sem rede)."""

    def test_amounts_and_rates(self):
        self.assertEqual(bankClient.cents("100"), 10000)
        self.assertEqual(bankClient.cents("50,25"), 5025)
        self.assertEqual(bankClient.cents("0.5"), 50)
        self.assertEqual(bankClient.basis_points("1.5"), 150)
        for text in ("0", "-3", "1.001", "abc", "inf", "-inf", "nan", "snan"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=text):
                bankClient.cents(text)
            with self.assertRaises(argparse.ArgumentTypeError, msg=text):
                bankClient.basis_points(text)

    def test_address(self):
        self.assertEqual(bankClient.address("10.0.0.1:5700"),
                         ("10.0.0.1", 5700))
        for text in ("10.0.0.1", ":5700", "host:", "host:abc", "host:70000"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=text):
                bankClient.address(text)

    def test_commands_are_validated_before_sending(self):
        def command(*argv):
            return bankClient.build_command(bankClient.parse_args(argv))

        self.assertEqual(command("transfer", "1", "4", "300"),
                         {"op": "TRANSFER", "account": 1, "target": 4,
                          "amount": 30000})
        self.assertEqual(command("interest", "1"),
                         {"op": "INTEREST", "basis_points": 100})
        # Valores que não caberiam nos campos int32/int64 do protobuf são
        # rejeitados aqui, com mensagem, e não como exceção do protobuf.
        for argv in (("deposit", "99999999999", "10"),
                     ("deposit", "-1", "10"),
                     ("deposit", "3", "99999999999999999999"),
                     ("transfer", "2", "2", "10"),
                     ("interest", "200")):
            with self.assertRaises(InvalidCommand, msg=argv):
                command(*argv)


if __name__ == "__main__":
    unittest.main()
