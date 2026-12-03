"""
8A-2B-10: render pipeline.

    RenderInput -> canonical render -> palette/panel transform -> vendor encoding -> wire artifact

Jádro (tento balík) zná šablonu, data, rozměry a obecnou sémantiku renderu. Wire formát výrobce řeší
encoder v adapter vrstvě (app/hardware/encoding.py = rozhraní, app/adapters/esl/encoders.py =
implementace); cenová pravidla sem ani do encoderu nepatří: cena přichází už vyřešená v RenderInput.
"""
