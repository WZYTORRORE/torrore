// MQTT WebSocket 客户端 - app.js (MQTT.js v3.1.1)
(function () {
    'use strict';

    var client = null;
    var connected = false;
    var subscribedTopics = [];

    // DOM 元素
    var hostInput = document.getElementById('host');
    var portInput = document.getElementById('port');
    var clientIdInput = document.getElementById('clientId');
    var usernameInput = document.getElementById('username');
    var passwordInput = document.getElementById('password');
    var keepAliveInput = document.getElementById('keepAlive');
    var cleanSessionCheck = document.getElementById('cleanSession');
    var connectBtn = document.getElementById('connectBtn');
    var disconnectBtn = document.getElementById('disconnectBtn');
    var statusBadge = document.getElementById('statusBadge');

    var subTopicInput = document.getElementById('subTopic');
    var subQosSelect = document.getElementById('subQos');
    var subscribeBtn = document.getElementById('subscribeBtn');
    var unsubscribeBtn = document.getElementById('unsubscribeBtn');
    var subscribedTopicsDiv = document.getElementById('subscribedTopics');

    var pubTopicInput = document.getElementById('pubTopic');
    var pubMessageInput = document.getElementById('pubMessage');
    var pubQosSelect = document.getElementById('pubQos');
    var retainCheck = document.getElementById('retain');
    var publishBtn = document.getElementById('publishBtn');

    var messageLog = document.getElementById('messageLog');
    var clearLogBtn = document.getElementById('clearLogBtn');

    // 生成唯一客户端ID
    function generateClientId() {
        return 'mqtt_web_' + Date.now() + '_' + Math.random().toString(16).substr(2, 8);
    }

    // 初始化客户端ID
    clientIdInput.value = generateClientId();

    // 日志输出
    function log(level, message) {
        var now = new Date().toLocaleTimeString();
        var colors = { info: '#4fc3f7', success: '#66bb6a', warning: '#ffa726', error: '#ef5350', pub: '#ab47bc', sub: '#26c6da' };
        var color = colors[level] || '#d4d4d4';
        var entry = document.createElement('div');
        entry.innerHTML = '<span style="color: #888;">[' + now + ']</span> <span style="color: ' + color + ';">' + message + '</span>';
        messageLog.appendChild(entry);
        messageLog.scrollTop = messageLog.scrollHeight;

        if (messageLog.children.length > 200) {
            messageLog.removeChild(messageLog.firstChild);
        }
    }

    // 更新连接状态UI
    function setConnectionState(state) {
        connected = state;
        connectBtn.disabled = state;
        disconnectBtn.disabled = !state;
        subscribeBtn.disabled = !state;
        unsubscribeBtn.disabled = !state;
        publishBtn.disabled = !state;

        hostInput.disabled = state;
        portInput.disabled = state;
        usernameInput.disabled = state;
        passwordInput.disabled = state;
        keepAliveInput.disabled = state;
        cleanSessionCheck.disabled = state;

        if (state) {
            statusBadge.className = 'badge badge-success';
            statusBadge.textContent = '已连接';
        } else {
            statusBadge.className = 'badge badge-secondary';
            statusBadge.textContent = '未连接';
            subscribedTopics = [];
            renderSubscribedTopics();
        }
    }

    // 渲染已订阅主题标签
    function renderSubscribedTopics() {
        subscribedTopicsDiv.innerHTML = '';
        if (subscribedTopics.length === 0) {
            subscribedTopicsDiv.innerHTML = '<small class="text-muted">暂无</small>';
            return;
        }
        subscribedTopics.forEach(function (topic) {
            var badge = document.createElement('span');
            badge.className = 'badge badge-info mr-1 mb-1';
            badge.textContent = topic;
            subscribedTopicsDiv.appendChild(badge);
        });
    }

    // 断开连接
    function disconnect() {
        if (client) {
            log('info', '正在断开连接...');
            client.end(false, function () {
                log('info', '已断开连接');
            });
            setConnectionState(false);
            client = null;
        }
    }

    // 连接
    function connect() {
        var host = hostInput.value.trim();
        var port = parseInt(portInput.value) || 8083;
        var clientId = clientIdInput.value.trim() || generateClientId();
        var username = usernameInput.value.trim() || undefined;
        var password = passwordInput.value.trim() || undefined;
        var keepAlive = parseInt(keepAliveInput.value) || 60;
        var cleanSession = cleanSessionCheck.checked;

        if (!host) {
            log('error', '请输入服务器地址');
            return;
        }

        // 如果已有连接，先断开
        if (client) {
            client.end(true);
            client = null;
        }

        // 自动判断 SSL
        var useSSL = (port === 443 || port === 8884 || port === 8084 || port === 8883);
        var protocol = useSSL ? 'wss://' : 'ws://';
        var url = protocol + host + ':' + port + '/mqtt';

        log('info', '正在连接 ' + url + ' ...');

        var options = {
            keepalive: keepAlive,
            clean: cleanSession,
            clientId: clientId,
            username: username,
            password: password,
            protocolVersion: 4,    // MQTT 3.1.1
            reconnectPeriod: 0     // 自行处理重连
        };

        try {
            client = mqtt.connect(url, options);
        } catch (e) {
            log('error', '创建客户端失败: ' + e.message);
            return;
        }

        client.on('connect', function () {
            log('success', '连接成功! 客户端ID: ' + (client.options.clientId || clientId));
            setConnectionState(true);
        });

        client.on('reconnect', function () {
            log('info', '正在重连...');
        });

        client.on('close', function () {
            if (connected) {
                log('warning', '连接已关闭');
                setConnectionState(false);
            }
        });

        client.on('offline', function () {
            log('warning', '客户端离线');
        });

        client.on('error', function (error) {
            log('error', '错误: ' + (error.message || error));
        });

        client.on('message', function (topic, payload) {
            log('sub', '收到消息 [' + topic + ']: ' + payload.toString());
        });
    }

    // 订阅主题
    function subscribe() {
        var topic = subTopicInput.value.trim();
        var qos = parseInt(subQosSelect.value);

        if (!topic) {
            log('error', '请输入订阅主题');
            return;
        }

        if (!client || !connected) {
            log('error', '请先连接服务器');
            return;
        }

        client.subscribe(topic, { qos: qos }, function (err) {
            if (err) {
                log('error', '订阅失败: ' + err.message);
            } else {
                log('success', '已订阅主题: ' + topic + ' (QoS: ' + qos + ')');
                if (subscribedTopics.indexOf(topic) === -1) {
                    subscribedTopics.push(topic);
                    renderSubscribedTopics();
                }
            }
        });
    }

    // 取消订阅
    function unsubscribe() {
        var topic = subTopicInput.value.trim();

        if (!topic) {
            log('error', '请输入要取消订阅的主题');
            return;
        }

        if (!client || !connected) {
            log('error', '请先连接服务器');
            return;
        }

        client.unsubscribe(topic, function (err) {
            if (err) {
                log('error', '取消订阅失败: ' + err.message);
            } else {
                log('success', '已取消订阅: ' + topic);
                var idx = subscribedTopics.indexOf(topic);
                if (idx !== -1) {
                    subscribedTopics.splice(idx, 1);
                    renderSubscribedTopics();
                }
            }
        });
    }

    // 发布消息
    function publish() {
        var topic = pubTopicInput.value.trim();
        var message = pubMessageInput.value;
        var qos = parseInt(pubQosSelect.value);
        var retain = retainCheck.checked;

        if (!topic) {
            log('error', '请输入发布主题');
            return;
        }

        if (!client || !connected) {
            log('error', '请先连接服务器');
            return;
        }

        client.publish(topic, message, { qos: qos, retain: retain }, function (err) {
            if (err) {
                log('error', '发布失败: ' + err.message);
            }
        });
        log('pub', '已发布 [' + topic + '] (QoS: ' + qos + (retain ? ', Retain' : '') + '): ' + message);
    }

    // 清空日志
    function clearLog() {
        messageLog.innerHTML = '';
        log('info', '日志已清空');
    }

    // 绑定事件
    connectBtn.addEventListener('click', connect);
    disconnectBtn.addEventListener('click', disconnect);
    subscribeBtn.addEventListener('click', subscribe);
    unsubscribeBtn.addEventListener('click', unsubscribe);
    publishBtn.addEventListener('click', publish);
    clearLogBtn.addEventListener('click', clearLog);

    // 键盘快捷键: Ctrl+Enter 发布消息
    pubMessageInput.addEventListener('keydown', function (e) {
        if (e.ctrlKey && e.key === 'Enter') {
            publish();
        }
    });

    // 页面初始化日志
    log('info', 'MQTT WebSocket 客户端已就绪 (MQTT v3.1.1)');
    log('info', '默认服务器: ' + hostInput.value + ':' + portInput.value);
})();
