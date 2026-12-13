package com.example.kafkalab.part2;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.ZoneId;

/**
 * 통계 서비스의 전용 DB(PostgreSQL) 집계 로직.
 * 멱등성 방어 없는 방식(applyNaive)과 eventId 기반 멱등 방식(applyIdempotent)을 비교한다.
 */
@Service
public class CargoDailyStatService {

	public static final ZoneId KST = ZoneId.of("Asia/Seoul");

	private final JdbcTemplate jdbcTemplate;

	public CargoDailyStatService(JdbcTemplate jdbcTemplate) {
		this.jdbcTemplate = jdbcTemplate;
	}

	/**
	 * 멱등성 방어 없이 무조건 +1 집계한다.
	 * 크래시 후 같은 이벤트가 재수신되면 통계가 중복 증가한다.
	 */
	@Transactional
	public void applyNaive(CargoArrivedEvent event) {
		LocalDate statDate = toKstDate(event);
		incrementStat(statDate);
	}

	/**
	 * processed_events(event_id UNIQUE) INSERT와 통계 +1을 같은 DB 트랜잭션으로 묶는다.
	 * 실제로 1행이 새로 삽입된 경우에만 집계를 갱신하므로, 중복 이벤트는 안전하게 무시된다.
	 */
	@Transactional
	public boolean applyIdempotent(CargoArrivedEvent event) {
		int inserted = jdbcTemplate.update(
				"INSERT INTO processed_events(event_id, processed_at) VALUES (?, NOW()) ON CONFLICT (event_id) DO NOTHING",
				event.eventId()
		);
		if (inserted == 0) {
			return false;
		}
		LocalDate statDate = toKstDate(event);
		incrementStat(statDate);
		return true;
	}

	public int getArrivedCount(LocalDate statDate) {
		Integer count = jdbcTemplate.query(
				"SELECT arrived_count FROM cargo_daily_stats WHERE stat_date = ?",
				rs -> rs.next() ? rs.getInt("arrived_count") : 0,
				statDate
		);
		return count == null ? 0 : count;
	}

	@Transactional
	public void resetAll() {
		jdbcTemplate.update("DELETE FROM processed_events");
		jdbcTemplate.update("DELETE FROM cargo_daily_stats");
	}

	private LocalDate toKstDate(CargoArrivedEvent event) {
		return event.occurredAt().atZoneSameInstant(KST).toLocalDate();
	}

	private void incrementStat(LocalDate statDate) {
		jdbcTemplate.update(
				"INSERT INTO cargo_daily_stats(stat_date, arrived_count) VALUES (?, 1) " +
						"ON CONFLICT (stat_date) DO UPDATE SET arrived_count = cargo_daily_stats.arrived_count + 1",
				statDate
		);
	}
}
