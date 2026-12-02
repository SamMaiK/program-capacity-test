import {
  BadRequestException,
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  Param,
  Post,
  UseGuards,
} from '@nestjs/common';
import { ApiTokenGuard } from '../auth/api-token.guard';
import { isIdentifier } from './identifiers';
import { ProgramsService } from './programs.service';

@Controller('programs')
@UseGuards(ApiTokenGuard)
export class ProgramsController {
  constructor(private readonly programsService: ProgramsService) {}

  @Post(':programId/reservations')
  reserve(
    @Param('programId') programId: string,
    @Body() body: unknown,
    @Headers('idempotency-key') requestKey: string | undefined,
  ) {
    this.validateIdentifier(programId);
    return this.programsService.reserve(programId, this.requireRequestKey(requestKey), body);
  }

  @Get(':programId/availability')
  availability(@Param('programId') programId: string) {
    this.validateIdentifier(programId);
    return this.programsService.availability(programId);
  }

  @Post(':programId/reservations/:invoiceId/release')
  @HttpCode(204)
  async release(
    @Param('programId') programId: string,
    @Param('invoiceId') invoiceId: string,
    @Headers('idempotency-key') requestKey: string | undefined,
  ): Promise<void> {
    this.validateIdentifier(programId);
    this.validateIdentifier(invoiceId);
    await this.programsService.release(programId, this.requireRequestKey(requestKey), invoiceId);
  }

  private requireRequestKey(value: string | undefined): string {
    if (typeof value !== 'string' || !/^[A-Za-z0-9._:-]{1,128}$/.test(value)) {
      throw new BadRequestException('Provide a valid Idempotency-Key header');
    }
    return value;
  }

  private validateIdentifier(value: unknown): asserts value is string {
    if (!isIdentifier(value)) {
      throw new BadRequestException('Invalid identifier');
    }
  }
}
