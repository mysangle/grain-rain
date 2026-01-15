# Grain Rain

* Learning Database Internals From [Turso](https://github.com/tursodatabase/turso)

# Structure

* main -> readline -> consume
* QueryRunner로부터 Statement 생성
* loop
  * Statement로부터 row 가져오기
  * loop
    * statement 실행 -> vdeb::StepResult
      * program 으로부터 step 실행
        * loop
          * instruction 실행 -> Result<InsnFunctionStepResult>
          * IO이면 io에 waker 설정 후 StepResult::IO 리턴
          * 모든 instruction이 끝나면 StepResult::Done 리턴
      * IO이면 loop 계속 실행
      * Done이면 loop 빠져나감
    * Ok(Some(row)) 이면 다음 row 가져오기 계속 진행
    * Ok(None) 이면 loop 종료(더이상 row가 없음)
  * 

