require('dotenv').config();
const { Pool } = require('pg');
const { faker } = require('@faker-js/faker');

// The DATABASE_URL is required
const pool = new Pool({
  connectionString: process.env.DATABASE_URL
});

async function seed() {
  const client = await pool.connect();
  try {
    const res = await client.query('SELECT COUNT(*) FROM users');
    if (parseInt(res.rows[0].count, 10) >= 100000) {
      console.log('Database already seeded (>=100,000 rows).');
      return;
    }

    console.log('Seeding database with 100,000+ records. This may take a moment...');
    const BATCH_SIZE = 5000;
    const TOTAL_TARGET = 100000;
    
    for (let i = 0; i < TOTAL_TARGET; i += BATCH_SIZE) {
      let values = [];
      let placeholders = [];
      let offset = 1;
      
      for (let j = 0; j < BATCH_SIZE; j++) {
        const createdAt = faker.date.recent({ days: 30 });
        const updatedAt = new Date(createdAt.getTime() + Math.random() * (Date.now() - createdAt.getTime()));
        const isDeleted = Math.random() < 0.05; // 5% deletion rate
        
        // Random UUID suffix for email to maintain uniqueness 
        // faker.internet.email() is occasionally not unique in 100K iterations
        const email = `${faker.word.noun()}.${Date.now()}.${i}.${j}@example.com`;
        
        values.push(faker.person.fullName(), email, createdAt, updatedAt, isDeleted);
        placeholders.push(`($${offset}, $${offset+1}, $${offset+2}, $${offset+3}, $${offset+4})`);
        offset += 5;
      }
      
      const query = `
        INSERT INTO users (name, email, created_at, updated_at, is_deleted)
        VALUES ${placeholders.join(', ')}
        ON CONFLICT (email) DO NOTHING
      `;
      await client.query(query, values);
      console.log(`Inserted batch: ${i + BATCH_SIZE} / ${TOTAL_TARGET}`);
    }
    console.log('Seeding complete.');
  } catch (error) {
    console.error('Error seeding DB:', error);
    process.exit(1);
  } finally {
    client.release();
    await pool.end();
  }
}

seed();
