package com.example.kafkalab.part4;

/**
 * 필수 필드 누락처럼 몇 번을 재시도해도 성공할 수 없는 영구 오류(독약 메시지).
 */
public class PermanentInvalidEventException extends RuntimeException {
	public PermanentInvalidEventException(String message) {
		super(message);
	}
}
