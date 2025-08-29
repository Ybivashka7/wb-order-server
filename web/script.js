
async function getOrder() {
    const orderId = document.getElementById('orderIdInput').value;
    const orderDetailsDiv = document.getElementById('orderDetails');
    orderDetailsDiv.innerHTML = ''; // Очищаем предыдущие результаты

    if (!orderId) {
        orderDetailsDiv.innerHTML = '<p class="error">Пожалуйста, введите ID заказа.</p>'; // Выводим сообщение об ошибке
        return;
    }
    try {
        const response = await fetch(`/order/${orderId}`);
        if (response.status === 404) {
            orderDetailsDiv.innerHTML = `<p class="error">Заказ с ID ${orderId} не найден.</p>`;
            return;
        }
        if (!response.ok) {
            throw new Error(`Ошибка HTTP! Статус: ${response.status}`);
        }
        const data = await response.json();
        orderDetailsDiv.innerHTML = `<pre>${JSON.stringify(data, null, 2)}</pre>`;
    } catch (error) {
        orderDetailsDiv.innerHTML = `<p class="error">Ошибка при получении заказа: ${error.message}</p>`;
        console.error('Ошибка при получении заказа:', error); // Выводим ошибку в консоль браузера
    }
}
