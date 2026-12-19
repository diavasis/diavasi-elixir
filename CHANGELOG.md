# Changelog

## 0.2.0

* Record batches carry `attempt_id` and `lease_deadline_unix_ms`. `ack/3` sends the attempt id from the batch just received. `ack/2` still sends attempt id 0.
* `nack/3` and `renew/2`. `Diavasi.Decision` is Ack, Retry, RetryAfter, or Poison. A handler that returns `nil` acks. `on_handler_error` is `:raise` (no Nack, same as 0.1.0), `:retry`, or `:poison`.
* `with_renew/4` extends a non-zero soft lease until the work returns. `auto_renew` defaults to off.
* Nack and Renew need a Diavasi server 0.15.0 or newer. RetryAfter needs 0.16.0 or newer.

## 0.1.0

First release of the Hex package `diavasi_client`.

* `Diavasi.Client.put_client/1` installs a `Diavasi.Client.Behaviour` implementation, including a Mox mock, in place of the real client.
* `Diavasi.HTTP.put_client/1` replaces `Mint.HTTP` for tests that still run the real client.
