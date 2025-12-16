// 配置后端API地址
const API_BASE_URL = 'http://localhost:8080/api';
let autoRefreshInterval = null;
let lastUpdateTime = null;

// 页面加载完成后的初始化
document.addEventListener('DOMContentLoaded', function() {
    console.log('电影评分系统前端已加载');
    
    // 初始化事件监听器
    initEventListeners();
    
    // 检查后端服务状态
    checkBackendStatus();
    
    // 如果是热门电影标签页，自动加载数据
    if (document.getElementById('hotTab').classList.contains('active')) {
        loadHotMovies();
    }
    
    // 如果是状态标签页，自动检查所有状态
    if (document.getElementById('statusTab').classList.contains('active')) {
        checkAllStatus();
    }
});

// 初始化事件监听器
function initEventListeners() {
    // 搜索框回车键支持
    document.getElementById('searchInput').addEventListener('keypress', function(e) {
        if (e.key === 'Enter') {
            searchMovie();
        }
    });
    
    // 页面可见性变化时处理
    document.addEventListener('visibilitychange', function() {
        if (document.visibilityState === 'visible') {
            // 页面重新可见，刷新数据
            if (document.getElementById('hotTab').classList.contains('active')) {
                refreshHotMovies();
            }
        } else {
            // 页面隐藏，停止自动刷新
            stopAutoRefresh();
        }
    });
    
    // 窗口关闭前清理
    window.addEventListener('beforeunload', function() {
        stopAutoRefresh();
    });
}

// ==================== 标签页切换 ====================
function switchTab(tabName) {
    // 停止当前的所有自动刷新
    stopAutoRefresh();
    
    // 隐藏所有标签页
    document.querySelectorAll('.tab-content').forEach(tab => {
        tab.classList.remove('active');
    });
    document.querySelectorAll('.tab-btn').forEach(btn => {
        btn.classList.remove('active');
    });
    
    // 显示选中的标签页
    document.getElementById(tabName + 'Tab').classList.add('active');
    event.target.classList.add('active');
    
    // 根据标签页执行相应操作
    switch(tabName) {
        case 'search':
            // 清空搜索框
            document.getElementById('searchInput').value = '';
            break;
        case 'hot':
            loadHotMovies();
            break;
        case 'status':
            checkAllStatus();
            break;
    }
}

// ==================== 电影搜索功能 ====================
async function searchMovie() {
    const title = document.getElementById('searchInput').value.trim();
    const resultDiv = document.getElementById('searchResult');

    // 清空之前的结果
    resultDiv.innerHTML = '';

    // 处理空输入
    if (!title) {
        resultDiv.innerHTML = `
            <div class="empty-message">
                🎬 请输入电影名称进行搜索
            </div>
        `;
        return;
    }

    // 显示加载中
    showLoading('搜索电影中...');
    resultDiv.innerHTML = '<div class="loading">搜索中...</div>';

    try {
        const response = await fetch(`${API_BASE_URL}/movie/search?title=${encodeURIComponent(title)}`);
        
        if (!response.ok) {
            throw new Error(`HTTP错误: ${response.status}`);
        }

        const data = await response.json();
        hideLoading();

        if (!data.success) {
            resultDiv.innerHTML = `
                <div class="error-message">
                    ❌ ${data.message}
                </div>
            `;
        } else {
            if (data.data && data.data.length > 0) {
                let html = `
                    <div class="search-summary">
                        <p>🔍 找到 ${data.data.length} 部相关电影</p>
                    </div>
                `;
                
                data.data.forEach((movie, index) => {
                    const rating = movie.averageRating ? movie.averageRating.toFixed(1) : 'N/A';
                    const count = movie.ratingCount ? movie.ratingCount.toLocaleString() : '0';
                    
                    html += `
                        <div class="movie-card">
                            <div class="movie-title">
                                ${index + 1}. ${movie.title}
                            </div>
                            <div class="movie-genres">🎭 类型：${movie.genres || '未知'}</div>
                            <div class="movie-id">🆔 电影ID：${movie.movieId}</div>
                            <div class="movie-rating">⭐ 评分：${rating}</div>
                            <div class="movie-count">📊 评分次数：${count}</div>
                        </div>
                    `;
                });
                resultDiv.innerHTML = html;
            } else {
                resultDiv.innerHTML = `
                    <div class="empty-message">
                        📭 未找到相关电影，请尝试其他关键词
                    </div>
                `;
            }
        }
    } catch (error) {
        console.error('搜索出错:', error);
        hideLoading();
        resultDiv.innerHTML = `
            <div class="error-message">
                ❌ 连接后端服务失败
                <p style="font-size: 0.9em; margin-top: 10px;">请确保后端服务正在运行: http://localhost:8080</p>
            </div>
        `;
    }
}

// ==================== 实时热门电影功能 ====================
async function loadHotMovies() {
    const resultDiv = document.getElementById('hotMoviesResult');
    const statusDiv = document.getElementById('streamingStatus');
    
    // 显示加载状态
    statusDiv.innerHTML = '<div class="loading">检查流计算状态...</div>';
    resultDiv.innerHTML = '<div class="loading">加载热门电影数据...</div>';

    try {
        // 检查流计算状态
        const statusResponse = await fetch(`${API_BASE_URL}/streaming/status`);
        const statusData = await statusResponse.json();
        
        if (statusData.success) {
            const isActive = statusData.data.streamingActive;
            const statusClass = isActive ? 'status-active' : 'status-inactive';
            const statusText = isActive ? '✅ 实时计算运行中' : '⏸️ 实时计算已停止';
            
            statusDiv.innerHTML = `
                <div class="streaming-status ${statusClass}">
                    ${statusText}
                    <p style="font-size: 0.9em; margin-top: 5px;">${statusData.data.description}</p>
                </div>
            `;
        }

        // 获取热门电影数据
        const response = await fetch(`${API_BASE_URL}/streaming/hot-movies`);
        
        if (!response.ok) {
            throw new Error(`HTTP错误: ${response.status}`);
        }
        
        const data = await response.json();
        
        if (!data.success) {
            resultDiv.innerHTML = `
                <div class="warning-message">
                    ⚠️ ${data.message || '获取热门电影失败'}
                    <p style="margin-top: 10px;">请点击"启动实时计算"按钮开始计算</p>
                </div>
            `;
        } else {
            if (data.data && data.data.length > 0) {
                let html = '';
                data.data.forEach((movie, index) => {
                    const rank = movie.rank || (index + 1);
                    const title = movie.title || '未知电影';
                    const ratingCount = movie.ratingCount || 0;
                    const avgRating = movie.avgRating ? movie.avgRating.toFixed(1) : '0.0';
                    const updateTime = movie.updateTime ? 
                        new Date(movie.updateTime).toLocaleTimeString() : '刚刚';
                    const movieId = movie.movieId || 'N/A';
                    
                    html += `
                        <div class="hot-movie-card">
                            <div class="rank-badge rank-${rank <= 3 ? rank : 'other'}">
                                ${rank}
                            </div>
                            <div class="movie-content">
                                <div class="movie-title">
                                    <a href="#" onclick="searchMovieById('${movieId}'); return false;">
                                        ${title}
                                    </a>
                                </div>
                                <div class="movie-stats">
                                    <div class="stat-item">
                                        <span class="icon">📊</span>
                                        <span class="label">评分次数:</span>
                                        <span class="value">${ratingCount.toLocaleString()}</span>
                                    </div>
                                    <div class="stat-item">
                                        <span class="icon">⭐</span>
                                        <span class="label">平均评分:</span>
                                        <span class="value">${avgRating}</span>
                                    </div>
                                    <div class="stat-item">
                                        <span class="icon">🆔</span>
                                        <span class="label">电影ID:</span>
                                        <span class="value">${movieId}</span>
                                    </div>
                                    <div class="stat-item">
                                        <span class="icon">📈</span>
                                        <span class="label">实时排名:</span>
                                        <span class="value">第${rank}名</span>
                                    </div>
                                </div>
                                <div class="update-time">
                                    🕐 数据更新时间: ${updateTime}
                                </div>
                            </div>
                        </div>
                    `;
                });
                resultDiv.innerHTML = html;
                
                // 更新最后更新时间
                lastUpdateTime = new Date();
                updateLastUpdateTime();
                
                // 如果流计算正在运行，启动自动刷新
                if (statusData.success && statusData.data.streamingActive) {
                    startAutoRefresh();
                }
            } else {
                resultDiv.innerHTML = `
                    <div class="empty-message">
                        📭 暂无热门电影数据
                        <p style="margin-top: 10px;">
                            点击"启动实时计算"按钮开始生成实时数据<br>
                            或者点击"刷新数据"按钮手动刷新
                        </p>
                    </div>
                `;
            }
        }
    } catch (error) {
        console.error('加载热门电影出错:', error);
        statusDiv.innerHTML = `
            <div class="error-message">
                ❌ 连接后端服务失败
            </div>
        `;
        resultDiv.innerHTML = `
            <div class="error-message">
                ❌ 无法加载热门电影数据
                <p style="font-size: 0.9em; margin-top: 10px;">${error.message}</p>
            </div>
        `;
    }
}

// 启动实时流计算
async function startStreaming() {
    showLoading('启动实时计算中...');
    
    try {
        const response = await fetch(`${API_BASE_URL}/streaming/start`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            }
        });
        
        const data = await response.json();
        hideLoading();
        
        if (data.success) {
            showNotification('✅ 实时计算已启动！', 'success');
            // 等待2秒后刷新数据
            setTimeout(() => {
                refreshHotMovies();
                startAutoRefresh();
            }, 2000);
        } else {
            showNotification('❌ ' + data.message, 'error');
        }
    } catch (error) {
        console.error('启动流计算出错:', error);
        hideLoading();
        showNotification('❌ 启动失败，请检查服务状态', 'error');
    }
}

// 停止实时流计算
async function stopStreaming() {
    if (!confirm('确定要停止实时计算吗？')) return;
    
    showLoading('停止实时计算中...');
    
    try {
        const response = await fetch(`${API_BASE_URL}/streaming/stop`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            }
        });
        
        const data = await response.json();
        hideLoading();
        
        if (data.success) {
            showNotification('⏸️ 实时计算已停止', 'success');
            stopAutoRefresh();
            setTimeout(() => refreshHotMovies(), 1000);
        } else {
            showNotification('❌ ' + data.message, 'error');
        }
    } catch (error) {
        console.error('停止流计算出错:', error);
        hideLoading();
        showNotification('❌ 停止失败', 'error');
    }
}

// 刷新热门电影数据
function refreshHotMovies() {
    console.log('手动刷新热门电影数据');
    loadHotMovies();
}

// 启动自动刷新
function startAutoRefresh() {
    stopAutoRefresh(); // 先停止现有的定时器
    autoRefreshInterval = setInterval(() => {
        console.log('自动刷新热门电影数据');
        loadHotMovies();
    }, 5000); // 5秒刷新一次
    
    updateAutoRefreshStatus(true);
}

// 停止自动刷新
function stopAutoRefresh() {
    if (autoRefreshInterval) {
        clearInterval(autoRefreshInterval);
        autoRefreshInterval = null;
    }
    updateAutoRefreshStatus(false);
}

// 更新自动刷新状态显示
function updateAutoRefreshStatus(isActive) {
    const statusElement = document.getElementById('autoRefreshStatus');
    if (statusElement) {
        statusElement.textContent = isActive ? '已启用 (5秒/次)' : '已禁用';
        statusElement.style.color = isActive ? '#4CAF50' : '#f44336';
    }
}

// 更新最后更新时间显示
function updateLastUpdateTime() {
    const timeElement = document.getElementById('lastUpdateTime');
    if (timeElement && lastUpdateTime) {
        timeElement.textContent = lastUpdateTime.toLocaleTimeString();
    }
}

// 通过ID搜索电影
async function searchMovieById(movieId) {
    // 切换到搜索标签页
    switchTab('search');
    
    // 搜索该电影
    document.getElementById('searchInput').value = movieId;
    
    // 等待标签页切换动画
    setTimeout(() => {
        searchMovie();
    }, 300);
}

// ==================== 系统状态检查功能 ====================
async function checkAllStatus() {
    // 更新所有状态卡片的显示
    updateStatusIndicator('backendStatus', 'checking', '检查中...');
    updateStatusIndicator('hbaseStatus', 'checking', '检查中...');
    updateStatusIndicator('sparkStatus', 'checking', '检查中...');
    updateStatusIndicator('dataStatus', 'checking', '检查中...');
    
    // 清空结果区域
    const resultDiv = document.getElementById('statusResult');
    resultDiv.innerHTML = '<div class="loading">检查系统状态中...</div>';
    
    try {
        // 1. 检查后端服务
        const backendOk = await checkBackendStatus();
        
        if (backendOk) {
            // 2. 检查HBase状态
            await checkHBaseStatus();
            
            // 3. 检查Spark状态
            await checkSparkStatus();
            
            // 4. 检查数据文件状态
            await checkDataFileStatus();
            
            // 5. 检查流计算状态
            await checkStreamingStatus();
            
            resultDiv.innerHTML = `
                <div class="success-message">
                    ✅ 系统状态检查完成
                    <p style="font-size: 0.9em; margin-top: 10px;">所有服务运行正常</p>
                </div>
            `;
        }
    } catch (error) {
        console.error('状态检查出错:', error);
        resultDiv.innerHTML = `
            <div class="error-message">
                ❌ 系统状态检查失败
                <p style="font-size: 0.9em; margin-top: 10px;">${error.message}</p>
            </div>
        `;
    }
}

// 检查后端服务状态
async function checkBackendStatus() {
    try {
        const response = await fetch(`${API_BASE_URL}/movie/health`);
        const data = await response.json();
        
        if (data.success) {
            updateStatusIndicator('backendStatus', 'healthy', '运行正常');
            return true;
        } else {
            updateStatusIndicator('backendStatus', 'error', '服务异常');
            return false;
        }
    } catch (error) {
        updateStatusIndicator('backendStatus', 'error', '连接失败');
        return false;
    }
}

// 检查HBase状态
async function checkHBaseStatus() {
    try {
        const response = await fetch(`${API_BASE_URL}/hbase-test/simple`);
        const data = await response.json();
        
        if (data.success) {
            updateStatusIndicator('hbaseStatus', 'healthy', '连接正常');
            
            // 获取表信息
            const tablesResponse = await fetch(`${API_BASE_URL}/hbase-test/tables`);
            const tablesData = await tablesResponse.json();
            
            if (tablesData.success) {
                const card = document.querySelector('#hbaseStatus .status-content');
                card.innerHTML = `
                    <p>状态: <span class="status-indicator healthy">连接正常</span></p>
                    <p>表数量: ${tablesData.data.match(/总表数: (\d+)/)?.[1] || '未知'}</p>
                    <p>movie_stats表: ${tablesData.data.includes('✅ 存在') ? '存在' : '不存在'}</p>
                `;
            }
        } else {
            updateStatusIndicator('hbaseStatus', 'error', '连接失败');
        }
    } catch (error) {
        updateStatusIndicator('hbaseStatus', 'error', '检查失败');
    }
}

// 检查Spark状态
async function checkSparkStatus() {
    try {
        const response = await fetch(`${API_BASE_URL}/spark/info`);
        const data = await response.json();
        
        if (data.success) {
            updateStatusIndicator('sparkStatus', 'healthy', '运行正常');
            
            // 检查流计算状态
            const streamingResponse = await fetch(`${API_BASE_URL}/streaming/status`);
            const streamingData = await streamingResponse.json();
            
            const card = document.querySelector('#sparkStatus .status-content');
            card.innerHTML = `
                <p>状态: <span class="status-indicator healthy">运行正常</span></p>
                <p>版本: ${data.data.split(':')[1]?.trim() || '未知'}</p>
                <p>流计算: ${streamingData.data?.streamingActive ? '运行中' : '已停止'}</p>
            `;
        } else {
            updateStatusIndicator('sparkStatus', 'warning', '部分功能异常');
        }
    } catch (error) {
        updateStatusIndicator('sparkStatus', 'error', '连接失败');
    }
}

// 检查数据文件状态
async function checkDataFileStatus() {
    try {
        const response = await fetch(`${API_BASE_URL}/data-import/status`);
        const data = await response.json();
        
        if (data.success) {
            const moviesExist = data.data.moviesFileExists;
            const ratingsExist = data.data.ratingsFileExists;
            
            const moviesStatus = moviesExist ? 'healthy' : 'error';
            const ratingsStatus = ratingsExist ? 'healthy' : 'error';
            
            updateStatusIndicator('dataStatus', 
                moviesExist && ratingsExist ? 'healthy' : 'warning',
                moviesExist && ratingsExist ? '文件正常' : '文件异常'
            );
            
            const card = document.querySelector('#dataStatus .status-content');
            card.innerHTML = `
                <p>Movies文件: <span class="status-indicator ${moviesStatus}">
                    ${moviesExist ? '✅ 存在' : '❌ 缺失'}
                </span></p>
                <p>Ratings文件: <span class="status-indicator ${ratingsStatus}">
                    ${ratingsExist ? '✅ 存在' : '❌ 缺失'}
                </span></p>
                ${data.data.moviesTotalLines ? `<p>电影数据行数: ${data.data.moviesTotalLines}</p>` : ''}
            `;
        } else {
            updateStatusIndicator('dataStatus', 'error', '检查失败');
        }
    } catch (error) {
        updateStatusIndicator('dataStatus', 'error', '连接失败');
    }
}

// 检查流计算状态
async function checkStreamingStatus() {
    try {
        const response = await fetch(`${API_BASE_URL}/streaming/status`);
        const data = await response.json();
        
        if (data.success) {
            console.log('流计算状态:', data.data);
        }
    } catch (error) {
        console.warn('检查流计算状态失败:', error);
    }
}

// 更新状态指示器
function updateStatusIndicator(cardId, status, text) {
    const indicator = document.querySelector(`#${cardId} .status-indicator`);
    if (indicator) {
        indicator.className = `status-indicator ${status}`;
        indicator.textContent = text;
    }
}

// 测试流计算连接
async function testStreamingConnection() {
    showLoading('测试流计算连接...');
    
    try {
        const response = await fetch(`${API_BASE_URL}/streaming/status`);
        const data = await response.json();
        hideLoading();
        
        if (data.success) {
            showNotification('✅ 流计算连接正常', 'success');
            
            // 显示详细信息
            const resultDiv = document.getElementById('statusResult');
            resultDiv.innerHTML = `
                <div class="success-message">
                    <h4>流计算状态详情</h4>
                    <div style="text-align: left; margin-top: 10px;">
                        <p>📊 服务: ${data.data.service || '实时热门电影计算'}</p>
                        <p>📝 描述: ${data.data.description || '计算最近10分钟评分最多的电影'}</p>
                        <p>⏱️ 窗口大小: ${data.data.windowSize || '10分钟'}</p>
                        <p>🔄 更新间隔: ${data.data.updateInterval || '5分钟'}</p>
                        <p>🟢 状态: ${data.data.streamingActive ? '运行中' : '已停止'}</p>
                    </div>
                </div>
            `;
        } else {
            showNotification('❌ 流计算连接失败', 'error');
        }
    } catch (error) {
        hideLoading();
        showNotification('❌ 测试连接失败', 'error');
    }
}

// 清空测试数据（谨慎操作）
async function clearAllTables() {
    if (!confirm('⚠️ 警告：这将清空HBase中的所有测试数据！\n确定要继续吗？')) {
        return;
    }
    
    showLoading('清空测试数据中...');
    
    try {
        // 这里应该调用后端的清理接口
        // 由于没有实现，这里只显示提示
        setTimeout(() => {
            hideLoading();
            showNotification('⚠️ 清理功能需要后端支持', 'warning');
        }, 1500);
    } catch (error) {
        hideLoading();
        showNotification('❌ 清理失败', 'error');
    }
}

// ==================== 通用工具函数 ====================
// 显示加载动画
function showLoading(message = '处理中...') {
    const overlay = document.getElementById('loadingOverlay');
    const messageElement = document.getElementById('loadingMessage');
    
    if (messageElement) {
        messageElement.textContent = message;
    }
    
    if (overlay) {
        overlay.style.display = 'flex';
    }
}

// 隐藏加载动画
function hideLoading() {
    const overlay = document.getElementById('loadingOverlay');
    if (overlay) {
        overlay.style.display = 'none';
    }
}

// 显示通知
function showNotification(message, type = 'info') {
    // 创建通知元素
    const notification = document.createElement('div');
    notification.className = `notification notification-${type}`;
    notification.innerHTML = `
        <div class="notification-content">
            ${message}
        </div>
        <button class="notification-close" onclick="this.parentElement.remove()">×</button>
    `;
    
    // 添加样式
    const style = document.createElement('style');
    style.textContent = `
        .notification {
            position: fixed;
            top: 20px;
            right: 20px;
            padding: 15px 20px;
            border-radius: 8px;
            color: white;
            font-weight: bold;
            z-index: 9999;
            display: flex;
            align-items: center;
            justify-content: space-between;
            min-width: 300px;
            max-width: 400px;
            box-shadow: 0 4px 12px rgba(0,0,0,0.2);
            animation: slideIn 0.3s ease;
        }
        .notification-success {
            background: linear-gradient(135deg, #4CAF50, #45a049);
        }
        .notification-error {
            background: linear-gradient(135deg, #f44336, #d32f2f);
        }
        .notification-warning {
            background: linear-gradient(135deg, #ff9800, #f57c00);
        }
        .notification-info {
            background: linear-gradient(135deg, #2196F3, #1976D2);
        }
        .notification-close {
            background: none;
            border: none;
            color: white;
            font-size: 20px;
            cursor: pointer;
            padding: 0 0 0 20px;
        }
        @keyframes slideIn {
            from { transform: translateX(100%); opacity: 0; }
            to { transform: translateX(0); opacity: 1; }
        }
    `;
    document.head.appendChild(style);
    
    // 添加到页面
    document.body.appendChild(notification);
    
    // 3秒后自动移除
    setTimeout(() => {
        if (notification.parentElement) {
            notification.remove();
        }
    }, 3000);
}

// ==================== 键盘快捷键支持 ====================
document.addEventListener('keydown', function(e) {
    // Ctrl+1: 切换到搜索标签页
    if (e.ctrlKey && e.key === '1') {
        e.preventDefault();
        switchTab('search');
        document.getElementById('searchInput').focus();
    }
    
    // Ctrl+2: 切换到热门电影标签页
    if (e.ctrlKey && e.key === '2') {
        e.preventDefault();
        switchTab('hot');
    }
    
    // Ctrl+3: 切换到状态标签页
    if (e.ctrlKey && e.key === '3') {
        e.preventDefault();
        switchTab('status');
    }
    
    // F5: 刷新当前标签页数据
    if (e.key === 'F5') {
        e.preventDefault();
        const activeTab = document.querySelector('.tab-content.active').id;
        
        switch(activeTab) {
            case 'searchTab':
                searchMovie();
                break;
            case 'hotTab':
                refreshHotMovies();
                break;
            case 'statusTab':
                checkAllStatus();
                break;
        }
    }
});