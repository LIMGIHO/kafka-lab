package com.example.kafkalab.part4;

/**
 * 외부 연동 타임아웃처럼 잠시 뒤 재시도하면 복구될 수 있는 일시 장애.
 */
public class TransientExternalException extends RuntimeException {
	public TransientExternalException(String message) {
		super(message);
	}
}
