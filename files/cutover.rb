require 'json'
require 'open3'
require 'pg'
require 'redis'

class Failed < StandardError; end

$stop = false
$seen = {}
trap('TERM') { $stop = true }

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def log(msg)
  $stdout.sync = true
  puts "#{Time.now.utc.strftime('%T.%L')} #{msg}"
end

def need(cond, msg)
  raise Failed, msg unless cond
end

def last_line(e)
  e.message.split("\n").map(&:strip).reject(&:empty?).last.to_s
end

def report(what, e)
  key = "#{what}: #{e.message}"
  return if $seen[key] && now - $seen[key] < 10
  $seen[key] = now
  log "#{what} 실패: #{last_line(e)}"
end

def persist(what, every: 1)
  loop do
    begin
      return yield
    rescue StandardError => e
      report(what, e)
    end
    sleep every
  end
end

module Kube
  NS = File.read('/var/run/secrets/kubernetes.io/serviceaccount/namespace').strip

  def self.run(*args, timeout: 20)
    out, status = Open3.capture2e('timeout', (timeout + 2).to_s, 'kubectl', '-n', NS, *args)
    raise Failed, out unless status.success?
    out
  end

  def self.get(kind, name)
    JSON.parse(run('get', kind, name, '-o', 'json'))
  end

  def self.patch(kind, name, body, *extra)
    run('patch', kind, name, '--type', 'merge', '-p', JSON.generate(body), *extra)
  end

  def self.ready?(obj)
    (obj.dig('status', 'conditions') || []).any? { |c| c['type'] == 'Ready' && c['status'] == 'True' }
  end
end

class Journal
  LABEL = 'planet.moe/cutover-state'

  def initialize(job)
    @job = job
  end

  def state
    Kube.get('job', @job).dig('metadata', 'labels', LABEL) || 'ready'
  end

  def move(from, to)
    loop do
      job = Kube.get('job', @job)
      return false unless (job.dig('metadata', 'labels', LABEL) || 'ready') == from
      begin
        Kube.patch('job', @job, {metadata: {resourceVersion: job.dig('metadata', 'resourceVersion'), labels: {LABEL => to}}})
        return true
      rescue Failed => e
        raise unless e.message.match?(/Conflict|object has been modified/)
      end
    end
  end
end

class Deadline
  def initialize(seconds, ignore_stop: false)
    @at = now + seconds
    @ignore_stop = ignore_stop
  end

  def check!(what = '전환')
    raise Failed, "#{what} 시간 초과" if now > @at
    raise Failed, "#{what} 종료 신호" if $stop && !@ignore_stop
  end

  def wait(what, within: nil)
    limit = within && now + within
    loop do
      return if yield
      check!(what)
      raise Failed, "#{what} 시간 초과" if limit && now > limit
      sleep 0.1
    end
  end
end

class RedisWork
  OLD = 'redis-old-seoul'

  def check
    svc = Kube.get('service', 'redis')
    need(svc.dig('spec', 'type') == 'ExternalName' && svc.dig('spec', 'externalName').to_s.start_with?("#{OLD}."), 'redis 서비스가 구 Redis를 가리키지 않음')
    need(info(OLD)['role'] == 'master', '구 Redis가 master가 아님')
    need(on(OLD) { |r| r.call('CONFIG', 'GET', 'min-replicas-to-write').last } == '0', '구 Redis min-replicas-to-write가 0이 아님')
    ip = new_ip
    case info(ip)['role']
    when 'master'
      need(on(ip) { |r| r.call('DBSIZE') } == 0, '새 Redis가 비어 있지 않음')
      attach(ip, Deadline.new(1200))
    when 'slave'
      need(info(ip)['master_host'] == OLD, '새 Redis가 구 Redis의 복제본이 아님')
      attach(ip, Deadline.new(1200))
    else
      raise Failed, '새 Redis 역할을 알 수 없음'
    end
  end

  def hold(deadline)
    seal(deadline)
  end

  def promote
    persist('새 Redis 승격') do
      if Kube.get('service', 'redis').dig('spec', 'type') == 'ExternalName'
        ip = new_ip
        i = info(ip)
        unless i['role'] == 'master' && i['master_replid2'] == info(OLD)['master_replid']
          attach(ip, Deadline.new(1200, ignore_stop: true)) if i['role'] == 'master'
          paused = seal(Deadline.new(10, ignore_stop: true))
          need(now - paused < 20, 'PAUSE 후 20초가 지남')
          on(ip) { |r| r.call('REPLICAOF', 'NO', 'ONE') }
        end
      end
    end
    persist('서비스 전환') do
      Kube.patch('service', 'redis', {spec: {type: 'ClusterIP', externalName: nil, selector: {app: 'redis'}}})
    end
    persist('run_id 확인') do
      need(info('redis')['run_id'] == info(new_ip)['run_id'], 'redis 호스트가 새 Redis를 가리키지 않음')
    end
    log '쓰기 열림'
    20.times do
      begin
        on(OLD) do |r|
          r.call('CLIENT', 'KILL', 'TYPE', 'normal')
          r.call('CLIENT', 'KILL', 'TYPE', 'pubsub')
        end
      rescue StandardError => e
        log "구 Redis 연결 정리 실패: #{e.message}"
      end
      sleep 1
    end
    begin
      on(OLD) { |r| r.call('CLIENT', 'UNPAUSE') }
    rescue StandardError => e
      log "구 Redis 재개 실패: #{e.message}"
    end
  end

  def finish
    persist('쓰기 확인') do
      need(on('redis') { |r| r.call('SET', 'cutover:check', '1', 'EX', '60') } == 'OK', 'SET 응답이 OK가 아님')
    end
  end

  def revert
    persist('구 Redis 되돌림') do
      on(OLD) do |r|
        r.call('CONFIG', 'SET', 'min-replicas-to-write', '0')
        r.call('CLIENT', 'UNPAUSE')
      end
    end
  end

  private

  def seal(deadline)
    sent = now
    ip = new_ip
    on(OLD) do |r|
      r.call('CONFIG', 'SET', 'min-replicas-to-write', '1')
      r.call('CLIENT', 'PAUSE', '30000', 'WRITE')
    end
    deadline.wait('쓰기 정지 후 복제 일치') { info(OLD)['master_repl_offset'].to_i == info(ip)['slave_repl_offset'].to_i }
    sent
  end

  def attach(ip, deadline)
    on(ip) { |r| r.call('REPLICAOF', OLD, '6379') }
    deadline.wait('복제 동기화') do
      o = info(OLD)
      n = info(ip)
      n['master_link_status'] == 'up' && n['master_sync_in_progress'] == '0' && (o['master_repl_offset'].to_i - n['slave_repl_offset'].to_i).abs < 1_048_576
    end
  end

  def new_ip
    pod = Kube.get('pod', 'redis-0')
    need(Kube.ready?(pod), 'redis-0이 Ready가 아님')
    pod.dig('status', 'podIP') || raise(Failed, 'redis-0 IP 없음')
  end

  def on(host)
    redis = Redis.new(host:, port: 6379, connect_timeout: 2, read_timeout: 5, write_timeout: 5, reconnect_attempts: 0)
    yield redis
  ensure
    redis&.close
  end

  def info(host)
    on(host) do |r|
      r.call('INFO').split("\r\n").reject { |l| l.start_with?('#') || !l.include?(':') }.map { |l| l.split(':', 2) }.to_h
    end
  end
end

class PostgresWork
  OLD = 'postgres-old-seoul'
  NEW = 'postgres-rw'
  CA = '/tmp/ca.crt'
  EXPECTED = 'planet = host=postgres-old-seoul'
  COND = "datname = 'planet' AND usename = 'planet' AND backend_type = 'client backend' AND pid <> pg_backend_pid()"
  KILL = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE #{COND}"
  OTHERS = "SELECT count(*) FROM pg_stat_activity WHERE #{COND}"

  def initialize
    File.write(CA, Dir.glob('/etc/postgres-ca/*.crt').sort.map { |f| File.read(f) }.join)
  end

  def check
    c = Kube.get('cluster', 'postgres')
    need(c.dig('spec', 'replica', 'enabled') == true, 'Cluster replica가 꺼져 있지 않음')
    need(c.dig('status', 'phase') == 'Cluster in healthy state', 'Cluster가 healthy가 아님')
    need(c.dig('status', 'readyInstances') == c.dig('spec', 'instances'), 'Cluster 인스턴스가 모두 Ready가 아님')
    need(!(c.dig('metadata', 'annotations') || {}).key?('cnpg.io/reconciliationLoop'), 'reconciliationLoop 주석이 남아 있음')
    cm = Kube.get('configmap', 'postgres-switch')
    need(cm.dig('data', 'target.ini').to_s.strip == EXPECTED, 'ConfigMap target.ini가 구 DB를 가리키지 않음')
    files = each_switch("cat /run/pgbouncer/target.ini && #{admin('SHOW STATE')} | grep -q 'active|yes'", 20)
    need(files.all? { |f| f.strip == EXPECTED }, 'switch의 target.ini가 구 DB를 가리키지 않거나 서로 다름')
    need(sql(OLD, 'SELECT pg_is_in_recovery()') == 'f', 'OLD가 복구 모드')
    need(sql(OLD, "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = 'planet'") == 'planet', 'OLD planet DB 소유자가 planet이 아님')
    need(sql(OLD, "SELECT count(*) FROM pg_db_role_setting s JOIN pg_database d ON d.oid = s.setdatabase, unnest(s.setconfig) AS cfg WHERE d.datname = 'planet' AND cfg LIKE 'default_transaction_read_only=%'") == '0', 'OLD에 planet 읽기 전용 설정이 남아 있음')
    need(sql(NEW, 'SELECT pg_is_in_recovery()') == 't', 'NEW가 복구 모드가 아님')
    need(sql(NEW, 'SELECT status FROM pg_stat_wal_receiver') == 'streaming', 'NEW 복제가 streaming이 아님')
    lsn = sql(OLD, 'SELECT pg_current_wal_lsn()::text')
    need(sql(NEW, "SELECT pg_wal_lsn_diff('#{lsn}', pg_last_wal_replay_lsn())").to_f.abs < 16 * 1024 * 1024, 'NEW 복제 지연이 16MB 이상')
  end

  def hold(deadline)
    each_switch(admin('PAUSE'), 15)
    log '쓰기 대기'
    sql(OLD, 'ALTER DATABASE planet SET default_transaction_read_only = on')
    deadline.wait('연결 정리', within: 5) do
      sql(OLD, KILL)
      sql(OLD, OTHERS).to_i.zero?
    end
    lsn = sql(OLD, 'SELECT pg_current_wal_insert_lsn()::text')
    sql(OLD, "SELECT pg_logical_emit_message(true, 'cutover', '')")
    deadline.wait('복제 적용') { sql(NEW, "SELECT pg_last_wal_replay_lsn() >= '#{lsn}'::pg_lsn") == 't' }
  end

  def promote
    persist('클러스터 분리') do
      c = Kube.get('cluster', 'postgres')
      if c.dig('spec', 'replica', 'enabled') == true
        Kube.patch('cluster', 'postgres', {metadata: {resourceVersion: c.dig('metadata', 'resourceVersion'), annotations: {'cnpg.io/reconciliationLoop' => 'disabled'}}, spec: {replica: {enabled: false}}})
      end
    end
    persist('승격 확인', every: 0.2) { need(sql(NEW, 'SELECT pg_is_in_recovery()') == 'f', '아직 복구 중') }
    log '승격됨'
    persist('쓰기 설정 해제') { sql(NEW, 'ALTER DATABASE planet RESET default_transaction_read_only') }
    persist('설정 파일 갱신') do
      Kube.patch('configmap', 'postgres-switch', {data: {'target.ini' => "planet = host=postgres-rw\n"}})
    end
    persist('pgbouncer 전환') do
      each_switch("sed -i 's/host=.*/host=postgres-rw/' /run/pgbouncer/target.ini && #{admin('RELOAD')} && #{resume_script(NEW)}", 20, complete: false)
    end
    log '쓰기 열림'
  end

  def finish
    persist('pgbouncer 재개') { resume_all(NEW) }
    persist('재조정 재개') do
      Kube.patch('cluster', 'postgres', {metadata: {annotations: {'cnpg.io/reconciliationLoop' => nil}}})
    end
    stable = nil
    loop do
      begin
        c = Kube.get('cluster', 'postgres')
        phase = c.dig('status', 'phase')
        if phase == 'Waiting for user action'
          switchover(c)
          stable = nil
        elsif phase == 'Cluster in healthy state' && c.dig('status', 'readyInstances') == c.dig('spec', 'instances')
          if stable.nil?
            resume_all(NEW)
            stable = now
          end
          if now - stable >= 60
            resume_all(NEW)
            return
          end
        else
          stable = nil
        end
      rescue StandardError => e
        stable = nil
        report('클러스터 확인', e)
        sleep 10
        next
      end
      sleep 1
    end
  end

  def revert
    persist('구 DB 되돌림') do
      sql(OLD, 'ALTER DATABASE planet RESET default_transaction_read_only', KILL)
    end
    persist('pgbouncer 복구') { resume_all(OLD) }
  end

  private

  def sql(host, *statements)
    conn = PG.connect(host:, port: 5432, dbname: 'planet', user: 'planet', password: ENV['DB_PASS'], sslmode: 'verify-ca', sslrootcert: CA, connect_timeout: 3, keepalives_idle: 3, keepalives_interval: 1, keepalives_count: 3, tcp_user_timeout: 5000, application_name: 'cutover', options: '-c default_transaction_read_only=off -c statement_timeout=5000')
    res = nil
    statements.each { |s| res = conn.exec(s) }
    res.values.dig(0, 0)
  ensure
    conn&.close
  end

  def admin(cmd)
    "psql -v ON_ERROR_STOP=1 -qAt -h /run/pgbouncer -p 5432 pgbouncer -c '#{cmd}'"
  end

  def live_switches(all: false)
    items = JSON.parse(Kube.run('get', 'pods', '-l', 'app=postgres-switch', '-o', 'json'))['items']
    all ? items : items.reject { |p| p.dig('metadata', 'deletionTimestamp') }
  end

  def check_switches
    live = live_switches
    need(live.size == Kube.get('deployment', 'postgres-switch').dig('spec', 'replicas'), 'switch 개수가 Deployment와 다름')
    need(live.all? { |p| Kube.ready?(p) }, 'switch 중 Ready가 아닌 것이 있음')
    live
  end

  def each_switch(script, timeout, complete: true)
    pods = complete ? check_switches : live_switches(all: true)
    threads = pods.map do |pod|
      name = pod.dig('metadata', 'name')
      deleting = !pod.dig('metadata', 'deletionTimestamp').nil?
      Thread.new do
        begin
          [true, Kube.run('exec', name, '-c', 'pgbouncer', '--', 'timeout', timeout.to_s, 'sh', '-c', script, timeout: timeout + 3)]
        rescue StandardError => e
          [deleting, "#{name}: #{e.message}"]
        end
      end
    end
    results = threads.map(&:value)
    check_switches unless complete
    failed = results.reject(&:first)
    raise Failed, failed.map(&:last).join("\n") unless failed.empty?
    results.map(&:last)
  end

  def resume_script(host)
    "grep -qx 'planet = host=#{host}' /run/pgbouncer/target.ini && #{admin('RECONNECT')} && { #{admin('SHOW STATE')} | grep -q 'active|yes' || { #{admin('RESUME')} && #{admin('SHOW STATE')} | grep -q 'active|yes'; }; }"
  end

  def resume_all(host)
    each_switch(resume_script(host), 20, complete: false)
  end

  def switchover(cluster)
    nxt = sql(NEW, "SELECT application_name FROM pg_stat_replication WHERE state = 'streaming' ORDER BY pg_wal_lsn_diff(sent_lsn, replay_lsn), application_name LIMIT 1")
    need(nxt.to_s.match?(/\Apostgres-\d+\z/), "다음 주 서버를 고를 수 없음: #{nxt}")
    log "주 서버 전환 시작: #{cluster.dig('status', 'currentPrimary')} -> #{nxt}"
    begin
      each_switch(admin('PAUSE'), 15)
      Kube.patch('cluster', 'postgres', {status: {targetPrimary: nxt, targetPrimaryTimestamp: Time.now.utc.strftime('%Y-%m-%dT%H:%M:%S.000000Z'), phase: 'Switchover in progress'}}, '--subresource=status')
      Deadline.new(60, ignore_stop: true).wait('주 서버 전환') do
        begin
          Kube.get('cluster', 'postgres').dig('status', 'currentPrimary') == nxt && sql(NEW, 'SELECT pg_is_in_recovery()') == 'f'
        rescue StandardError
          false
        end
      end
    ensure
      persist('pgbouncer 재개') { resume_all(NEW) }
    end
  end
end

class Cutover
  def initialize(work, journal)
    @work = work
    @journal = journal
  end

  def run
    case persist('상태 읽기') { @journal.state }
    when 'ready' then start
    when 'started', 'reverting' then revert
    when 'promoting' then forward
    when 'promoted' then finish
    end
  end

  private

  def start
    begin
      @work.check
    rescue StandardError => e
      exit 1 if $stop
      log "전환 거부: #{last_line(e)}"
      persist('거부 기록') { @journal.move('ready', 'refused') }
      return
    end
    exit 1 if $stop
    return run unless @journal.move('ready', 'started')
    log '전환 시작'
    begin
      deadline = Deadline.new(40)
      @work.hold(deadline)
      deadline.check!
      @journal.move('started', 'promoting')
    rescue StandardError => e
      log "보류 실패: #{e.message}"
    end
    settle
  end

  def settle
    state = persist('상태 읽기') { @journal.state }
    %w[started reverting reverted].include?(state) ? revert : run
  end

  def revert
    persist('되돌림 기록') { @journal.move('started', 'reverting') }
    return run unless %w[reverting reverted].include?(persist('상태 읽기') { @journal.state })
    @work.revert
    persist('되돌림 완료 기록') { @journal.move('reverting', 'reverted') }
    log '되돌림 완료, 쓰기 재개'
  end

  def forward
    @work.promote
    persist('승격 기록') { @journal.move('promoting', 'promoted') }
    log '승격 완료, 쓰기 열림'
    finish
  end

  def finish
    @work.finish
    persist('완료 기록') { @journal.move('promoted', 'done') }
    log '전환 완료'
  end
end

work = case ARGV[0]
       when 'redis' then RedisWork.new
       when 'postgres' then PostgresWork.new
       else abort('usage: ruby cutover.rb redis|postgres')
       end
Cutover.new(work, Journal.new(ENV.fetch('JOB_NAME'))).run
