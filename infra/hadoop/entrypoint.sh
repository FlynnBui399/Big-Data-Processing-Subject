#!/bin/bash
set -euo pipefail

as_hadoop() {
    runuser -u "$HADOOP_USER" -- "$@"
}

wait_for_master() {
    local host=dinhkhuong-master port=9000
    echo "Chờ NameNode tại $host:$port"
    for ((attempt=0; attempt<120; attempt++)); do
        if (echo > "/dev/tcp/$host/$port") 2>/dev/null; then
            return
        fi
        sleep 2
    done
    echo "Hết thời gian chờ NameNode tại $host:$port" >&2
    return 1
}

role=${1:-}
case "$role" in
    master|worker) ;;
    *) echo 'Chọn vai trò master hoặc worker.' >&2; exit 2 ;;
esac

if [[ -n ${NODE_USER:-} ]] && ! id -u "$NODE_USER" >/dev/null 2>&1; then
    useradd --create-home --shell /bin/bash "$NODE_USER"
fi

mkdir -p /hadoop/dfs/{name,data} /hadoop/yarn/{local,logs} /hadoop/tmp
chown -R "$HADOOP_USER:$HADOOP_USER" /hadoop

case "$role" in
    master)
        if [ ! -d /hadoop/dfs/name/current ]; then
            as_hadoop hdfs namenode -format -nonInteractive
        fi
        as_hadoop hdfs --daemon start namenode
        as_hadoop hdfs --daemon start secondarynamenode
        as_hadoop yarn --daemon start resourcemanager
        as_hadoop hdfs dfsadmin -safemode wait
        as_hadoop hdfs dfs -mkdir -p /mr-history/tmp /mr-history/done /lakehouse/warehouse
        as_hadoop hdfs dfs -chmod 1777 /mr-history/tmp /lakehouse/warehouse
        as_hadoop mapred --daemon start historyserver
        ;;
    worker)
        wait_for_master
        as_hadoop hdfs --daemon start datanode
        as_hadoop yarn --daemon start nodemanager
        ;;
esac

exec tail -n 30 -F "$HADOOP_HOME"/logs/*.log
