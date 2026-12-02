# Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
"""e2e/run.sh's stand-in for the etcd3 package: rppd hands every CPython function an ETCD
client, and the import has to succeed (else each event fails, RPPD-E028). The e2e's functions
use no ETCD, so this stand-in takes the place of a real etcd3 install."""


class _Client:
    def __init__(self, *a, **kw):
        self.args = (a, kw)

    def __getattr__(self, name):
        raise RuntimeError("etcd3 stand-in: no " + name)


def client(*a, **kw):
    return _Client(*a, **kw)
