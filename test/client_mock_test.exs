defmodule Diavasi.ClientMockTest do
  use ExUnit.Case, async: false

  import Mox

  alias Diavasi.Client
  alias Diavasi.Client.Mock

  setup :verify_on_exit!

  setup do
    previous = Application.get_env(:diavasi_client, :client)
    Client.put_client(Mock)

    on_exit(fn ->
      Client.reset_client()

      if previous do
        Application.put_env(:diavasi_client, :client, previous)
      end
    end)

    :ok
  end

  test "put_client forwards calls to a Mox mock" do
    pid = self()

    expect(Mock, :start_link, fn opts ->
      assert opts[:group] == "demo"
      {:ok, pid}
    end)

    assert {:ok, ^pid} = Client.start_link(group: "demo")

    expect(Mock, :next_batch, fn ^pid -> {:ok, %{batch_id: 1}} end)
    assert {:ok, %{batch_id: 1}} = Client.next_batch(pid)

    expect(Mock, :ack, fn ^pid, 1 -> :ok end)
    assert :ok = Client.ack(pid, 1)

    expect(Mock, :ack, fn ^pid, 1, 4 -> :ok end)
    assert :ok = Client.ack(pid, 1, 4)

    batch = %Diavasi.Data.V1.RecordBatch{batch_id: 1, attempt_id: 4}
    expect(Mock, :nack, fn ^pid, ^batch, %Diavasi.Decision.Retry{} -> :ok end)
    assert :ok = Client.nack(pid, batch, %Diavasi.Decision.Retry{})

    expect(Mock, :renew, fn ^pid, ^batch -> :ok end)
    assert :ok = Client.renew(pid, batch)

    expect(Mock, :leave, fn ^pid -> :ok end)
    assert :ok = Client.leave(pid)

    expect(Mock, :disconnect, fn ^pid -> :ok end)
    assert :ok = Client.disconnect(pid)

    expect(Mock, :stream, fn ^pid -> [%{batch_id: 1}] end)
    assert [%{batch_id: 1}] = Client.stream(pid)

    expect(Mock, :run, fn opts ->
      assert opts[:total] == 1
      {:ok, [1], [1]}
    end)

    assert {:ok, [1], [1]} = Client.run(total: 1)
    assert :ok = Client.reset_client()
    assert Application.get_env(:diavasi_client, :client) == nil
  end
end
