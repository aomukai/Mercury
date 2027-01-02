        await asyncio.sleep(0)
    def test_concurrent_duplicates_deliver_once(self):
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        async def notify_concurrently():
            return await asyncio.gather(
                self.manager._notify({"action": "notify", "event": valid_event()}),
                self.manager._notify({"action": "notify", "event": valid_event()}))
        first, second = asyncio.run(notify_concurrently())
        self.assertEqual((first["duplicate"], second["duplicate"]), (False, True))
        self.assertEqual(len(adapter.sent), 1)


            ("gateway result", (502, "Notification delivery failed.")),