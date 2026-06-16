// 切到测试数据库
db = db.getSiblingDB('crowd_test');

// 清空测试集合（幂等）
db.ad_creatives.drop();

// 插入测试数据
db.ad_creatives.insertMany([
  {
    ad_id: 'ad_test_001',
    name: 'Hotpot Promo',
    advertiser_id: 'adv_test_001',
    creative_type: 'banner',
    content: {
      title: '火锅 8 折',
      image_url: 'https://example.com/hotpot.jpg',
      cta_text: '立即抢购'
    },
    targeting: {
      cuisine: ['火锅'],
      cities: ['上海'],
      age_range: [18, 50]
    },
    status: 'active',
    created_at: new Date()
  },
  {
    ad_id: 'ad_test_002',
    name: 'Sichuan Discount',
    advertiser_id: 'adv_test_002',
    creative_type: 'video',
    content: {
      title: '川菜满 100-30',
      video_url: 'https://example.com/sichuan.mp4',
      cta_text: '查看活动'
    },
    targeting: {
      cuisine: ['川菜'],
      cities: ['北京', '上海'],
      age_range: [25, 60]
    },
    status: 'active',
    created_at: new Date()
  }
]);

// 创建索引
db.ad_creatives.createIndex({ ad_id: 1 }, { unique: true });
db.ad_creatives.createIndex({ advertiser_id: 1 });
db.ad_creatives.createIndex({ status: 1 });
