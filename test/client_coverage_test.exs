defmodule Diavasi.ClientCoverageTest do
  use ExUnit.Case, async: false

  import Mox

  alias Diavasi.Client
  alias Diavasi.HTTP
  alias Diavasi.HTTP.Mock
  alias Diavasi.HTTPScript
  alias Mix.Tasks.Diavasi.Consume

  alias Diavasi.Data.V1.{
    Ack,
    Envelope,
    ErrorMessage,
    Heartbeat,
    HelloAck,
    Joined,
    Nack,
    Record,
    RecordBatch,
    Renew
  }

  setup :set_mox_global
  setup :verify_on_exit!

  setup do
    previous = Application.get_env(:diavasi_client, :http_client)
    HTTP.put_client(Mock)

    on_exit(fn ->
      HTTP.reset_client()
      restore(:http_client, previous)
    end)

    :ok
  end

  test "run acks each batch and leaves" do
    agent =
      script([
        [data(hello_ack())],
        [status(200), data(joined()), data(batch(1, [1])), data(batch(2, [2, 3]))]
      ])

    assert {:ok, [1, 2, 3], [1, 2]} = Client.run(opts(total: 3))

    assert sent_bodies(agent) == [
             :hello,
             :join_group,
             :flow_control,
             {:ack, 1, 0},
             {:ack, 2, 0},
             :leave,
             :eof
           ]
  end

  test "halt_after disconnects without Leave" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(7, [4]))],
        [data(heartbeat()), data(batch(8, [5]))]
      ])

    assert {:ok, [4], [7]} = Client.run(opts(total: 8, halt_after: 1))
    assert :leave not in sent_bodies(agent)
    assert {:ack, 7, 0} in sent_bodies(agent)
    assert :heartbeat in sent_bodies(agent)
  end

  test "stream yields until the session is done" do
    _agent =
      script([
        [data(hello_ack())],
        [headers([{"grpc-status", "0"}]), data(joined()), data(batch(1, [9]))],
        [{:done, make_ref()}]
      ])

    assert {:ok, pid} = Client.start_link(opts())
    assert [%{batch_id: 1}] = pid |> Client.stream() |> Enum.to_list()
  end

  test "stream raises a protocol error" do
    _agent =
      script([
        [data(hello_ack())],
        [data(joined())],
        [data(error_frame(5, "not running"))]
      ])

    assert {:ok, pid} = Client.start_link(opts())

    assert_raise RuntimeError, "protocol error 5: not running", fn ->
      pid |> Client.stream() |> Enum.to_list()
    end
  end

  test "handshake reports protocol, grpc, status, close, and unexpected frames" do
    assert {:error, "protocol error 5: not running"} =
             Client.run(fail_after([data(error_frame(5, "not running"))], total: 1))

    assert {:error, "grpc 16: not authorized"} =
             Client.run(
               fail_after(
                 [
                   {:headers, make_ref(),
                    [{"grpc-status", "16"}, {"grpc-message", "not%20authorized"}]}
                 ],
                 total: 1
               )
             )

    assert {:error, "grpc 401: "} = Client.run(fail_after([status(401)], total: 1))
    assert {:error, "stream closed"} = Client.run(fail_after([{:done, make_ref()}], total: 1))

    assert {:error, "unexpected frame " <> _} =
             Client.run(
               fail_after([data(%Envelope{version: 1, body: {:nack, %Nack{batch_id: 1}}})],
                 total: 1
               )
             )
  end

  test "a refused connection and an http2 failure are errors" do
    script([], connect: {:error, :econnrefused})
    assert {:error, ":econnrefused"} = Client.run(opts(total: 1))

    script([
      [data(hello_ack())],
      {:error, :closed}
    ])

    assert {:error, "http2 error :closed"} = Client.run(opts(total: 1))
  end

  test "a split frame is assembled before the join" do
    full = frame(hello_ack())
    <<head::binary-size(3), tail::binary>> = full

    script([
      [{:data, make_ref(), head}],
      [{:headers, make_ref(), [{"content-type", "application/grpc"}]}, {:data, make_ref(), tail}],
      [data(joined()), data(batch(1, [1]))]
    ])

    assert {:ok, [1], [1]} = Client.run(opts(total: 1))
  end

  test "a heartbeat during the handshake and a trailing done close the stream" do
    script([
      [data(heartbeat()), data(hello_ack())],
      [
        data(joined()),
        data(%Envelope{version: 1, body: {:nack, %Nack{batch_id: 9}}}),
        data(batch(1, [1])),
        {:done, make_ref()}
      ]
    ])

    assert {:ok, pid} = Client.start_link(opts())
    assert [%{batch_id: 1}] = pid |> Client.stream() |> Enum.to_list()
    assert :ok = Client.ack(pid, 1)
    assert :ok = Client.leave(pid)
  end

  test "a grpc trailer without a message fails the handshake" do
    assert {:error, "grpc 14: "} =
             Client.run(fail_after([headers([{"grpc-status", "14"}])], total: 1))
  end

  test "a heartbeat alone is followed by another read" do
    script([
      [data(hello_ack())],
      [data(joined())],
      [data(heartbeat())],
      [data(batch(1, [6]))]
    ])

    assert {:ok, [6], [1]} = Client.run(opts(total: 1))
  end

  test "errors after Joined are returned from run" do
    script([
      [data(hello_ack())],
      [data(joined()), data(error_frame(4, "bad batch"))]
    ])

    assert {:error, "protocol error 4: bad batch"} = Client.run(opts(total: 1))

    script([
      [data(hello_ack())],
      [data(joined())],
      {:error, :closed}
    ])

    assert {:error, "http2 error :closed"} = Client.run(opts(total: 1))

    script([
      [data(hello_ack())],
      [data(joined())],
      [headers([{"grpc-status", "13"}, {"grpc-message", "internal"}])]
    ])

    assert {:error, "grpc 13: internal"} = Client.run(opts(total: 1))
  end

  test "an empty session is an incomplete consume" do
    assert {:error, "incomplete consume records=0 batches=0"} =
             Client.run(
               fail_after([{:done, make_ref()}],
                 hello: true,
                 joined: true,
                 total: 1
               )
             )
  end

  test "disconnect is a no-op after the process has stopped" do
    script([
      [data(hello_ack())],
      [data(joined()), data(batch(1, [1]))]
    ])

    assert {:ok, pid} = Client.start_link(opts())
    assert :ok = Client.disconnect(pid)
    assert :ok = Client.disconnect(pid)
  end

  test "the consume task prints ids and exits on a protocol error" do
    script([
      [data(hello_ack())],
      [data(joined()), data(batch(3, [8]))]
    ])

    output =
      ExUnit.CaptureIO.capture_io(fn ->
        Consume.run(~w(--addr 127.0.0.1:1 --ca ca.pem --token t --group g --total 1))
      end)

    assert output =~ "record_ids 8"
    assert output =~ "batch_ids 3"
    assert output =~ "ack_attempts 0"
    assert output =~ "deliveries 0"
    assert output =~ "renews 0"

    script([
      [data(hello_ack())],
      [data(joined()), data(batch(1, [1], 5))],
      [data(batch(1, [1], 6))]
    ])

    redelivered =
      ExUnit.CaptureIO.capture_io(fn ->
        Consume.run(~w(--addr 127.0.0.1:1 --ca ca.pem --token t --group g --total 1 --nack-first))
      end)

    assert redelivered =~ "redelivered 5 6"
    assert redelivered =~ "ack_attempts 6"
    assert redelivered =~ "deliveries 5 6"
    assert redelivered =~ "record_ids 1"

    script([
      [data(hello_ack())],
      [data(joined()), data(batch(1, [1], 5))],
      [data(batch(1, [1], 8))]
    ])

    delayed =
      ExUnit.CaptureIO.capture_io(fn ->
        Consume.run(
          ~w(--addr 127.0.0.1:1 --ca ca.pem --token t --group g --total 1 --retry-after-ms 15)
        )
      end)

    assert delayed =~ "retry_gap_ms "
    assert delayed =~ "record_ids 1"

    script([
      [data(hello_ack())],
      [data(error_frame(5, "not running"))]
    ])

    assert catch_exit(
             ExUnit.CaptureIO.capture_io(:stderr, fn ->
               Consume.run(~w(--addr 127.0.0.1:1 --ca ca.pem --token t --group g --total 1))
             end)
           ) == {:shutdown, 5}

    script([], connect: {:error, :econnrefused})

    assert catch_exit(
             ExUnit.CaptureIO.capture_io(:stderr, fn ->
               Consume.run(~w(--addr 127.0.0.1:1 --ca ca.pem --token t --group g --total 1))
             end)
           ) == {:shutdown, 1}
  end

  test "run acks with the batch attempt id" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(4, [1], 9))]
      ])

    assert {:ok, [1], [4]} = Client.run(opts(total: 1))
    assert {:ack, 4, 9} in sent_bodies(agent)
  end

  test "nack first retries then acks the redelivery" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1, 2], 5))],
        [data(batch(1, [1, 2], 6))]
      ])

    assert {:ok, [1, 2], [1], stats} = Client.run(opts(total: 2, nack_first: true, stats: true))
    assert stats.ack_attempts == [6]
    assert stats.deliveries == [5, 6]
    assert stats.redelivered == [{5, 6}]
    assert {:nack, 1, 5, false, :NACK_CLASS_RETRYABLE, "", 0} in sent_bodies(agent)
    assert {:ack, 1, 6} in sent_bodies(agent)
  end

  test "poison record omits that batch and counts toward total" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1], 3)), data(batch(2, [2], 4))]
      ])

    assert {:ok, [2], [2], stats} = Client.run(opts(total: 2, poison_record: 1, stats: true))
    assert stats.ack_attempts == [4]
    assert {:nack, 1, 3, true, :NACK_CLASS_POISON, "demo_poison", 0} in sent_bodies(agent)
  end

  test "retry after records the gap until redelivery" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1], 5))],
        [data(batch(1, [1], 8))]
      ])

    assert {:ok, [1], [1], stats} = Client.run(opts(total: 1, retry_after_ms: 5, stats: true))
    assert stats.deliveries == [5, 8]
    assert is_integer(stats.retry_gap_ms) and stats.retry_gap_ms >= 0

    assert {:nack, 1, 5, false, :NACK_CLASS_RETRY_AFTER, "", 5} in sent_bodies(agent)
  end

  test "a bad nack reason is not sent" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1], 2))]
      ])

    assert {:ok, pid} = Client.start_link(opts())
    assert {:ok, batch} = Client.next_batch(pid)

    assert_raise ArgumentError, fn ->
      Client.nack(pid, batch, %Diavasi.Decision.Poison{reason: "Nope"})
    end

    refute Enum.any?(sent_bodies(agent), &match?({:nack, _, _, _, _, _, _}, &1))
    Client.disconnect(pid)
  end

  test "handle acks nil, poisons, and maps a raised error" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1], 9)), data(batch(2, [2], 10)), data(batch(3, [3], 11))]
      ])

    assert {:ok, pid} = Client.start_link(opts())
    assert {:ok, first} = Client.next_batch(pid)
    assert :ok = Client.handle(pid, first, fn -> nil end)

    assert {:ok, second} = Client.next_batch(pid)

    assert :ok =
             Client.handle(pid, second, fn -> %Diavasi.Decision.Poison{reason: "demo_poison"} end)

    assert {:ok, third} = Client.next_batch(pid)

    assert :ok =
             Client.handle(pid, third, fn -> raise "boom" end, on_handler_error: :retry)

    assert {:ack, 1, 9} in sent_bodies(agent)
    assert {:nack, 2, 10, true, :NACK_CLASS_POISON, "demo_poison", 0} in sent_bodies(agent)
    assert {:nack, 3, 11, false, :NACK_CLASS_RETRYABLE, "handler_error", 0} in sent_bodies(agent)

    assert_raise RuntimeError, fn ->
      Client.handle(pid, third, fn -> raise "boom" end)
    end

    Client.disconnect(pid)
  end

  test "auto renew fires again before a slow settle" do
    deadline = System.system_time(:millisecond) + 300

    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1], 4, deadline))]
      ])

    assert {:ok, _ids, _batches, stats} =
             Client.run(opts(total: 1, slow_ms: 700, auto_renew: true, stats: true))

    renews = for {:renew, 1, 4} <- sent_bodies(agent), do: :ok
    assert stats.renews >= 2
    assert length(renews) == stats.renews
  end

  test "auto renew skips a zero deadline" do
    agent =
      script([
        [data(hello_ack())],
        [data(joined()), data(batch(1, [1], 4, 0))]
      ])

    assert {:ok, [1], [1], stats} =
             Client.run(opts(total: 1, slow_ms: 30, auto_renew: true, stats: true))

    assert stats.renews == 0
    refute Enum.any?(sent_bodies(agent), &match?({:renew, _, _}, &1))
  end

  defp fail_after(messages, opts) do
    {hello, opts} = Keyword.pop(opts, :hello, true)
    {joined, opts} = Keyword.pop(opts, :joined, false)

    steps =
      []
      |> then(fn steps -> if hello, do: steps ++ [[data(hello_ack())]], else: steps end)
      |> then(fn steps -> if joined, do: steps ++ [[data(joined())]], else: steps end)
      |> Kernel.++([messages])

    script(steps)
    opts(opts)
  end

  defp script(responses, script_opts \\ []) do
    HTTPScript.install(responses, script_opts)
  end

  defp opts(extra \\ []),
    do: [addr: "127.0.0.1:1", ca: "ca.pem", token: "t", group: "demo"] ++ extra

  defp sent_bodies(agent) do
    Enum.flat_map(HTTPScript.sent(agent), &body_names/1)
  end

  defp body_names(:eof), do: [:eof]

  defp body_names(<<0, len::32, payload::binary-size(len), rest::binary>>) do
    [body_name(Envelope.decode(payload)) | body_names(rest)]
  end

  defp body_names(<<>>), do: []

  defp body_name(%Envelope{body: {:hello, _}}), do: :hello
  defp body_name(%Envelope{body: {:join_group, _}}), do: :join_group
  defp body_name(%Envelope{body: {:flow_control, _}}), do: :flow_control

  defp body_name(%Envelope{body: {:ack, %Ack{batch_id: id, attempt_id: attempt}}}),
    do: {:ack, id, attempt}

  defp body_name(%Envelope{body: {:nack, %Nack{} = nack}}) do
    {:nack, nack.batch_id, nack.attempt_id, nack.poison, nack.class, nack.reason,
     nack.retry_after_ms}
  end

  defp body_name(%Envelope{body: {:renew, %Renew{} = renew}}),
    do: {:renew, renew.batch_id, renew.attempt_id}

  defp body_name(%Envelope{body: {:leave, _}}), do: :leave
  defp body_name(%Envelope{body: {:heartbeat, _}}), do: :heartbeat

  defp data(envelope), do: {:data, make_ref(), frame(envelope)}
  defp status(code), do: {:status, make_ref(), code}
  defp headers(list), do: {:headers, make_ref(), list}

  defp frame(envelope) do
    bin = Envelope.encode(envelope)
    <<0, byte_size(bin)::32, bin::binary>>
  end

  defp hello_ack, do: %Envelope{version: 1, body: {:hello_ack, %HelloAck{protocol_version: 1}}}

  defp joined,
    do: %Envelope{version: 1, body: {:joined, %Joined{group_id: "demo", consumer_id: "elixir"}}}

  defp batch(id, record_ids, attempt \\ 0, deadline \\ 0) do
    records = Enum.map(record_ids, &%Record{record_id: &1, payload: "x"})

    %Envelope{
      version: 1,
      body:
        {:record_batch,
         %RecordBatch{
           batch_id: id,
           records: records,
           attempt_id: attempt,
           lease_deadline_unix_ms: deadline
         }}
    }
  end

  defp error_frame(code, message) do
    %Envelope{version: 1, body: {:error, %ErrorMessage{code: code, message: message}}}
  end

  defp heartbeat, do: %Envelope{version: 1, body: {:heartbeat, %Heartbeat{}}}

  defp restore(key, nil), do: Application.delete_env(:diavasi_client, key)
  defp restore(key, value), do: Application.put_env(:diavasi_client, key, value)
end
