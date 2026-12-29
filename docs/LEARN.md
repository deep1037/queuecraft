# QueueCraft - Hinglish Guide

QueueCraft jobs ko priority aur scheduled queue me rakhta hai. Worker ready queue se job uthata hai, timeout ke saath execute karta hai aur failure par exponential backoff retry karta hai. Retries exhaust hone par job dead-letter state me jaata hai. Yeh at-least-once delivery hai: crash ke baad same job dobara chal sakta hai, isliye handler idempotent hona chahiye.
